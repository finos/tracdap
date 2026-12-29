/*
 * Licensed to the Fintech Open Source Foundation (FINOS) under one or
 * more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * FINOS licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with the
 * License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.finos.tracdap.svc.orch.service;

import org.finos.tracdap.api.*;
import org.finos.tracdap.api.internal.RuntimeJobStatus;
import org.finos.tracdap.api.internal.InternalMetadataApiGrpc.InternalMetadataApiBlockingStub;
import org.finos.tracdap.common.cache.CacheEntry;
import org.finos.tracdap.common.config.ConfigFormat;
import org.finos.tracdap.common.config.ConfigHelpers;
import org.finos.tracdap.common.config.ConfigKeys;
import org.finos.tracdap.common.config.ConfigManager;
import org.finos.tracdap.common.config.ConfigParser;
import org.finos.tracdap.common.exception.*;
import org.finos.tracdap.common.grpc.RequestMetadata;
import org.finos.tracdap.common.grpc.UserMetadata;
import org.finos.tracdap.common.metadata.MetadataBundle;
import org.finos.tracdap.common.metadata.MetadataCodec;
import org.finos.tracdap.common.metadata.MetadataUtil;
import org.finos.tracdap.common.metadata.ResourceBundle;
import org.finos.tracdap.common.middleware.GrpcClientState;
import org.finos.tracdap.common.middleware.GrpcConcern;
import org.finos.tracdap.common.plugin.PluginRegistry;
import org.finos.tracdap.common.service.IJobValidationHook;
import org.finos.tracdap.common.service.JobValidation;
import org.finos.tracdap.common.service.TenantConfigManager;
import org.finos.tracdap.common.validation.Validator;
import org.finos.tracdap.common.validation.consistency.JobTemplateConsistencyValidator;
import org.finos.tracdap.config.JobResult;
import org.finos.tracdap.config.PlatformConfig;
import org.finos.tracdap.metadata.*;

import com.google.protobuf.Descriptors;
import io.grpc.Context;
import io.grpc.Deadline;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.finos.tracdap.common.metadata.MetadataConstants.TRAC_JOB_STATUS_ATTR;


public class JobProcessor {

    private static final Descriptors.MethodDescriptor SUBMIT_JOB_METHOD = OrchestratorServiceProto.getDescriptor()
            .findServiceByName("TracOrchestratorApi")
            .findMethodByName("submitJob");

    private static final Descriptors.MethodDescriptor VALIDATE_JOB_METHOD = OrchestratorServiceProto.getDescriptor()
            .findServiceByName("TracOrchestratorApi")
            .findMethodByName("validateJob");

    static final Duration PROGRESS_READ_DEADLINE = Duration.ofSeconds(2);
    static final Duration PROGRESS_REUSE_TIME = Duration.ofSeconds(3);
    static final Duration PROGRESS_RETENTION_TIME = Duration.ofSeconds(30);

    private static final Set<JobStatusCode> PROGRESS_STATUS = Set.of(
            JobStatusCode.SUBMITTED, JobStatusCode.RUNNING, JobStatusCode.FINISHING);

    private final Logger log = LoggerFactory.getLogger(getClass());

    private final GrpcConcern commonConcerns;
    private final PluginRegistry registry;

    private final InternalMetadataApiBlockingStub metaClient;
    private final TracStorageApiGrpc.TracStorageApiBlockingStub storageClient;
    private final IJobExecutor<?> executor;

    private final ConfigParser configParser = new ConfigParser();
    private final Validator validator = new Validator();

    // TODO: Refactor into this class
    private final JobProcessorHelpers lifecycle;

    // checkJob runs on any orch-svc thread, entries are replaced whole and completed once, never changed after
    // A read in progress is an incomplete entry, callers that poll meanwhile wait for its outcome
    private final ConcurrentHashMap<String, CompletableFuture<ProgressRead>> progressReads = new ConcurrentHashMap<>();
    private Clock clock = Clock.systemUTC();


    public JobProcessor(
            TenantConfigManager tenantState,
            GrpcConcern commonConcerns,
            PluginRegistry registry) {

        this.commonConcerns = commonConcerns;
        this.registry = registry;

        this.metaClient = registry.getSingleton(InternalMetadataApiBlockingStub.class);
        this.storageClient = registry.getSingleton(TracStorageApiGrpc.TracStorageApiBlockingStub.class);
        this.executor = registry.getSingleton(JobExecutor.class);

        var platformConfig = registry.getSingleton(ConfigManager.class).loadRootConfigObject(PlatformConfig.class);

        this.lifecycle = new JobProcessorHelpers(platformConfig.getExecutor(), tenantState, commonConcerns, registry);
    }

    public JobState newJob(JobRequest request, GrpcClientState clientState) {

        var jobState = new JobState();

        jobState.tenant = request.getTenant();
        jobState.jobRequest = request;
        jobState.jobType = request.getJob().getJobType();
        jobState.definition = request.getJob();

        jobState.clientState = clientState;
        jobState.requestMetadata = RequestMetadata.get(Context.current());
        jobState.userMetadata = UserMetadata.get(Context.current());

        jobState.tracStatus = JobStatusCode.PREPARING;

        return jobState;
    }

    /**
     * Build and validate the job launched from a template, ready to submit.
     *
     * <p>The arguments are checked against the template, then the built job is checked as a submitted job is,
     * with errors about an argument's target reported against the argument.</p>
     */
    public JobState prepareLaunch(JobLaunchRequest request, GrpcClientState clientState) {

        var jobState = clientCallState(request.getTenant(), clientState);
        var client = lifecycle.configureClient(metaClient, jobState);

        var templateSelector = request.getTemplate();

        Tag templateTag;

        try {
            templateTag = client.readObject(MetadataReadRequest.newBuilder()
                    .setTenant(request.getTenant())
                    .setSelector(templateSelector)
                    .build());
        }
        catch (StatusRuntimeException e) {

            if (e.getStatus().getCode() == Status.Code.NOT_FOUND) {
                var message = String.format("Job template not found: [%s]", MetadataUtil.objectKey(templateSelector));
                throw new EConsistencyValidation(message);
            }

            throw e;
        }

        var templateKey = MetadataUtil.objectKey(templateSelector);
        var bundle = new MetadataBundle(
                Map.of(templateKey, templateTag.getHeader()),
                Map.of(MetadataUtil.objectKey(templateTag.getHeader()), templateTag.getDefinition()),
                Map.of());

        validator.validateConsistency(request, bundle, ResourceBundle.empty());

        var template = templateTag.getDefinition().getJobTemplate();
        var job = JobTemplateLogic.buildJob(template, request);

        var jobRequest = JobRequest.newBuilder()
                .setTenant(request.getTenant())
                .setJob(job)
                .addAllJobAttrs(request.getJobAttrsList())
                .build();

        try {

            validator.validateFixedMethod(jobRequest, SUBMIT_JOB_METHOD);

            var launchRequest = jobRequest.toBuilder()
                    .setJob(job.toBuilder().setTemplate(templateSelector))
                    .build();

            return assembleAndValidate(newJob(launchRequest, clientState));
        }
        catch (EValidation e) {
            throw JobTemplateLogic.argumentErrors(template, e);
        }
    }

    /**
     * Validate a job template and save it, as a new object or a new version.
     */
    public TagHeader saveJobTemplate(MetadataWriteRequest request, boolean isUpdate, GrpcClientState clientState) {

        var template = request.getDefinition().getJobTemplate();

        // The fields of the job are checked as for a job request, with the path arguments filled in

        var staticCheck = JobRequest.newBuilder()
                .setTenant(request.getTenant())
                .setJob(JobTemplateLogic.staticCheckJob(template))
                .build();

        validator.validateFixedMethod(staticCheck, VALIDATE_JOB_METHOD);

        var jobState = clientCallState(request.getTenant(), clientState);
        jobState.jobType = template.getJob().getJobType();
        jobState.definition = template.getJob();

        try {

            jobState = lifecycle.loadMetadata(jobState);

            for (var arg : template.getInputsMap().values())
                if (arg.hasObjectId())
                    loadRestrictedObject(jobState, arg.getObjectId(), JobTemplateConsistencyValidator.inputTypes());

            for (var arg : template.getModelsMap().values())
                if (arg.hasObjectId())
                    loadRestrictedObject(jobState, arg.getObjectId(), List.of(ObjectType.MODEL));

            jobState = lifecycle.loadResources(jobState);
        }
        catch (StatusRuntimeException e) {

            if (e.getStatus().getCode() == Status.Code.NOT_FOUND)
                throw new EConsistencyValidation("One or more items used in this job template could not be found");

            throw e;
        }

        validator.validateConsistency(template, jobState.metadata, jobState.resources);

        var client = lifecycle.configureClient(metaClient, jobState);

        return isUpdate
                ? client.updateObject(request)
                : client.createObject(request);
    }

    // A restricted object is checked at its latest version, under whichever of its possible types it has
    private void loadRestrictedObject(JobState jobState, String objectId, List<ObjectType> objectTypes) {

        var client = lifecycle.configureClient(metaClient, jobState);

        for (var selector : JobTemplateConsistencyValidator.restrictedObjectSelectors(objectId, objectTypes)) {

            try {

                var tag = client.readObject(MetadataReadRequest.newBuilder()
                        .setTenant(jobState.tenant)
                        .setSelector(selector)
                        .build());

                var objectKey = MetadataUtil.objectKey(tag.getHeader());

                jobState.metadata.addToBundle(
                        Map.of(MetadataUtil.objectKey(selector), tag.getHeader()),
                        Map.of(objectKey, tag.getDefinition()),
                        Map.of(objectKey, tag.toBuilder().clearDefinition().build()));

                return;
            }
            catch (StatusRuntimeException e) {

                var code = e.getStatus().getCode();

                if (code != Status.Code.NOT_FOUND && code != Status.Code.FAILED_PRECONDITION)
                    throw e;
            }
        }
    }

    private JobState clientCallState(String tenant, GrpcClientState clientState) {

        var jobState = new JobState();

        jobState.tenant = tenant;
        jobState.clientState = clientState;
        jobState.requestMetadata = RequestMetadata.get(Context.current());
        jobState.userMetadata = UserMetadata.get(Context.current());

        return jobState;
    }

    public JobStatus getStatus(JobState jobState) {

        var status = JobStatus.newBuilder();

        if (jobState.jobId != null)
            status.setJobId(jobState.jobId);

        status.setStatusCode(jobState.tracStatus);

        if (jobState.statusMessage != null)
            status.setStatusMessage(jobState.statusMessage);

        // This is a work-around because the new orchestration logic sets tracStatus before the results are saved
        // We need to merge the remaining logic in JobLifecycle into JobProcessor
        // Then tracStatus can be set on a new state object prior to saving and before updating the cache

        if (jobState.tracStatus == JobStatusCode.SUCCEEDED || jobState.tracStatus == JobStatusCode.FAILED) {
            if (jobState.cacheStatus.startsWith("EXECUTOR_") || jobState.cacheStatus.startsWith("RESULTS_")) {
                status.setStatusCode(JobStatusCode.FINISHING);
                status.clearStatusMessage();
            }
        }

        return status.build();
    }

    public JobStatus checkJob(JobStatusRequest request, TagSelector jobSelector, Optional<JobState> cachedJob) {

        // Jobs are not removed when they finish, an instance may never see the job it polled finish
        var now = clock.instant();
        progressReads.entrySet().removeIf(entry -> pastRetention(entry.getValue(), now));

        // A cached job is only reported to callers in its own tenant
        if (cachedJob.isPresent() && cachedJob.get().tenant.equals(request.getTenant())) {

            var status = getStatus(cachedJob.get());

            if (!PROGRESS_STATUS.contains(status.getStatusCode()))
                return status;

            return readProgress(cachedJob.get())
                    .map(progress -> status.toBuilder().setProgress(progress).build())
                    .orElse(status);
        }

        var clientState = commonConcerns.prepareClientCall(Context.current());

        return lifecycle.getStatusFromMetadata(request.getTenant(), jobSelector, clientState);
    }

    public JobState assembleAndValidate(JobState jobState) {

        var newState = jobState.clone();

        try {

            // Load in all the objects and resources referenced by the job
            newState = lifecycle.loadMetadata(newState);
            newState = lifecycle.loadResources(newState);

            // Semantic validation (job consistency)
            validator.validateConsistency(newState.definition, newState.metadata, newState.resources);

            var hook = registry.trySingleton(IJobValidationHook.class);

            if (hook != null)
                hook.validate(new JobValidation(
                        newState.tenant, newState.definition,
                        newState.metadata, newState.userMetadata));

            // Apply any transformations specific to the job type
            // Including this step during validation will catch more errors before jobs are submitted
            newState = lifecycle.applyTransform(newState);

            newState.tracStatus = JobStatusCode.VALIDATED;

            return newState;
        }
        catch (StatusRuntimeException e) {

            // Special handling for NOT_FOUND errors while querying the metadata service
            // Treat these as consistency validation errors
            // A better solution would be to allow partial response for batch load and pass to the validator
            if (e.getStatus().getCode() == Status.Code.NOT_FOUND)
                throw new EConsistencyValidation("One or more items used in this job could not be found");

            throw e;
        }
    }

    public JobState saveInitialMetadata(JobState jobState) {

        var newState = jobState.clone();

        // The job definition was prepared in assembleAndValidate() - write it to the metadata store
        newState = lifecycle.saveJobDefinition(newState);

        // Preallocate IDs that will be used by the runtime for output objects
        newState = lifecycle.preallocateObjectIds(newState);

        // Create the job instruction - this is what will go to the executor
        newState = lifecycle.buildJobConfig(newState);

        newState.tracStatus = JobStatusCode.QUEUED;
        newState.cacheStatus = CacheStatus.QUEUED_IN_TRAC;

        return newState;
    }

    public JobState scheduleLaunch(JobState jobState) {

        var newState = jobState.clone();
        newState.tracStatus = JobStatusCode.PREPARING;
        newState.cacheStatus = CacheStatus.LAUNCH_SCHEDULED;

        return updateMetadata(newState);
    }

    private JobState updateMetadata(JobState jobState) {

        var newState = jobState.clone();

        var userAuth = lifecycle.configureClient(metaClient, jobState);

        newState.jobId = lifecycle.writeJobTag(jobState, priorJobId -> {

            var writeRequest = MetadataWriteRequest.newBuilder()
                    .setTenant(jobState.tenant)
                    .setObjectType(ObjectType.JOB)
                    .setPriorVersion(MetadataUtil.selectorFor(priorJobId))  // prior version selector
                    .addTagUpdates(TagUpdate.newBuilder()
                            .setAttrName(TRAC_JOB_STATUS_ATTR)
                            .setValue(MetadataCodec.encodeValue(jobState.tracStatus.name())))
                    .build();

            return userAuth.updateTag(writeRequest);
        });

        return newState;
    }

    public JobState launchJob(JobState jobState) {

        // TODO: Use a submission ID to avoid clash on repeat

        var jobExecutor = stronglyTypedExecutor();

        // Translate secrets for runtime resources before sending to the runtime
        // The resulting sys config is never saved to the job cache
        var sysConfig = lifecycle.translateSecrets(jobState.sysConfig, jobState.tenant);

        // All jobs are submitted as one-shot for now
        var executorState = jobExecutor.submitOneshotJob(jobState.jobId, jobState.jobConfig, sysConfig);

        log.info("Job has been sent to the executor: [{}]", jobState.jobKey);

        var newState = jobState.clone();
        newState.tracStatus = JobStatusCode.SUBMITTED;
        newState.cacheStatus = CacheStatus.SENT_TO_EXECUTOR;
        newState.executorState = executorState;
        newState.runtimeStatus = null;
        newState.runtimeResult = null;

        return newState;
    }

    public List<RuntimeJobStatus> pollExecutorJobs(List<CacheEntry<JobState>> jobs) {

        // TODO: Handle errors decoding the executor state, in stronglyTypeState()
        // This could happen if e.g. the platform configuration is changed with a new executor
        // Probably the job should be failed and removed from the cache

        // TODO: Use listJobs() to avoid polling jobs individually
        // Requires support from all executors, or use a feature flag

        var jobStatusList = new ArrayList<RuntimeJobStatus>(jobs.size());

        var jobExecutor = stronglyTypedExecutor();

        for (var job : jobs) {

            var jobState = job.value();

            if (jobState.executorState != null) {

                // TODO: Errors can relate to the executor or individual jobs
                // For individual job errors, jobs should be aborted after a number of retries

                var executorState = stronglyTypedState(jobExecutor, jobState.executorState);
                var jobStatus = jobExecutor.getJobStatus(executorState);

                jobStatusList.add(jobStatus);
            }
            else {

                var unknownStatus = RuntimeJobStatus.newBuilder()
                        .setStatusCode(JobStatusCode.JOB_STATUS_CODE_NOT_SET)
                        .build();

                jobStatusList.add(unknownStatus);
            }
        }

        return jobStatusList;
    }

    public JobState recordJobStatus(JobState jobState, RuntimeJobStatus runtimeStatus) {

        var newState = jobState.clone();
        newState.runtimeStatus = runtimeStatus;

        log.info("Job status received from executor: [{}]", newState.jobKey);

        switch (runtimeStatus.getStatusCode()) {

            // Initial state, executor has not updated

            case PENDING:
                return jobState;

            // Change to SUBMITTED / RUNNING state is significant, send update to metadata service

            case SUBMITTED:
            case VALIDATED:
            case QUEUED:

                newState.tracStatus = JobStatusCode.SUBMITTED;
                newState.cacheStatus = CacheStatus.QUEUED_IN_EXECUTOR;
                return updateMetadata(newState);

            case PREPARING:
            case RUNNING:
                newState.tracStatus = JobStatusCode.RUNNING;
                newState.cacheStatus = CacheStatus.RUNNING_IN_EXECUTOR;
                return updateMetadata(newState);

            // Completed states will be reported when the job results are fully assembled
            // Do not send metadata updates here for finishing states

            case FINISHING:
                newState.tracStatus = JobStatusCode.FINISHING;
                newState.cacheStatus = CacheStatus.EXECUTOR_COMPLETE;
                return newState;

            case SUCCEEDED:
                newState.tracStatus = JobStatusCode.FINISHING;
                newState.cacheStatus = CacheStatus.EXECUTOR_SUCCEEDED;
                return newState;

            case FAILED:
                newState.tracStatus = JobStatusCode.FAILED;
                newState.cacheStatus = CacheStatus.EXECUTOR_FAILED;
                newState.statusMessage = runtimeStatus.getStatusMessage();
                newState.errorDetail = runtimeStatus.getErrorDetail();

                log.error("Execution failed for [{}]: {}", newState.jobKey, runtimeStatus.getStatusMessage());
                log.error("Error detail for [{}]\n{}", newState.jobKey, runtimeStatus.getErrorDetail());

                return newState;

            // TODO: Handling for CANCELLED
            // Cancellation is not supported yet, but will need to be handled here when it is

            // If executor status could not be determined, treat this as a failure
            // This will cause the job to be reported as failed and trigger job cleanup

            // TODO: Can we allow STATUS_UNKNOWN to happen a few times before recording a failure?
            // E.g. to handle intermittent errors talking to the executor

            case JOB_STATUS_CODE_NOT_SET:
            case UNRECOGNIZED:
            default:

                newState.tracStatus = JobStatusCode.FAILED;
                newState.cacheStatus = CacheStatus.EXECUTOR_FAILED;
                newState.statusMessage = "Job status could not be determined";

                return newState;
        }
    }

    void setClock(Clock clock) {
        this.clock = clock;
    }

    Set<String> progressReadsHeld() {
        return Set.copyOf(progressReads.keySet());
    }

    private Optional<JobProgress> readProgress(JobState jobState) {

        var now = clock.instant();

        if (jobState.jobConfig == null)
            return Optional.empty();

        var properties = jobState.jobConfig.getPropertiesMap();
        var storageKey = properties.get(ConfigKeys.RESULT_STORAGE_LOCATION);
        var progressPath = properties.get(ConfigKeys.RESULT_PROGRESS_PATH);

        // Jobs submitted before progress existed have no progress path
        if (storageKey == null || progressPath == null)
            return Optional.empty();

        // Polls inside the reuse time get the last outcome, whatever the number of callers
        // Only the caller that replaces an expired entry reads the snapshot
        while (true) {

            var priorEntry = progressReads.get(jobState.jobKey);
            var priorRead = priorEntry != null ? priorEntry.getNow(null) : null;

            if (priorEntry != null && (priorRead == null || priorRead.reuseUntil.isAfter(now)))
                return Optional.ofNullable(priorEntry.join().progress);

            var nextEntry = new CompletableFuture<ProgressRead>();

            var claimed = priorEntry != null
                    ? progressReads.replace(jobState.jobKey, priorEntry, nextEntry)
                    : progressReads.putIfAbsent(jobState.jobKey, nextEntry) == null;

            if (claimed) {
                var read = readAndComplete(jobState, storageKey, progressPath, priorRead, nextEntry, now);
                return Optional.ofNullable(read.progress);
            }
        }
    }

    private ProgressRead readAndComplete(
            JobState jobState, String storageKey, String progressPath,
            ProgressRead priorRead, CompletableFuture<ProgressRead> entry, Instant now) {

        // Callers waiting on the entry always get an outcome, even if the read throws
        var read = priorRead != null
                ? new ProgressRead(now, priorRead.progress, priorRead.snapshotSeen)
                : new ProgressRead(now, null, false);

        try {
            read = readSnapshot(jobState, storageKey, progressPath, priorRead, now);
            return read;
        }
        finally {
            entry.complete(read);
        }
    }

    private static boolean pastRetention(CompletableFuture<ProgressRead> entry, Instant now) {

        var read = entry.getNow(null);

        return read != null && read.retainUntil.isBefore(now);
    }

    private ProgressRead readSnapshot(
            JobState jobState, String storageKey, String progressPath,
            ProgressRead priorRead, Instant now) {

        var snapshotSeen = priorRead != null && priorRead.snapshotSeen;
        var priorProgress = priorRead != null ? priorRead.progress : null;

        // One deadline covers the whole read, a deadline is absolute so it is applied per call
        var deadline = Deadline.after(PROGRESS_READ_DEADLINE.toMillis(), TimeUnit.MILLISECONDS);

        try {

            var clientState = commonConcerns.prepareClientCall(Context.ROOT);
            var client = clientState.configureClient(storageClient);

            // Reading a file that does not exist yet logs an error in the data service, so check first
            if (!snapshotSeen) {

                var existsRequest = StorageRequest.newBuilder()
                        .setTenant(jobState.tenant)
                        .setStorageKey(storageKey)
                        .setStoragePath(progressPath)
                        .build();

                if (!client.withDeadline(deadline).exists(existsRequest).getExists())
                    return new ProgressRead(now, null, false);
            }

            var readRequest = StorageReadRequest.newBuilder()
                    .setTenant(jobState.tenant)
                    .setStorageKey(storageKey)
                    .setStoragePath(progressPath)
                    .build();

            var snapshot = client.withDeadline(deadline).readSmallFile(readRequest);

            // A newer runtime may write fields this version does not know
            var progress = configParser.parseConfig(
                    snapshot.getContent().toByteArray(), ConfigFormat.JSON,
                    JobProgress.class, /* leniency = */ true);

            return new ProgressRead(now, progress, true);
        }
        catch (ETrac | StatusRuntimeException e) {

            // A missing or partly written snapshot is normal while a job runs, the last snapshot read is kept
            log.debug("Job progress not available for [{}]: {}", jobState.jobKey, e.getMessage());

            return new ProgressRead(now, priorProgress, snapshotSeen);
        }
    }

    private static final class ProgressRead {

        final Instant reuseUntil;
        final Instant retainUntil;
        final JobProgress progress;
        final boolean snapshotSeen;

        ProgressRead(Instant readTime, JobProgress progress, boolean snapshotSeen) {
            this.reuseUntil = readTime.plus(PROGRESS_REUSE_TIME);
            this.retainUntil = readTime.plus(PROGRESS_RETENTION_TIME);
            this.progress = progress;
            this.snapshotSeen = snapshotSeen;
        }
    }

    public JobState fetchJobResult(JobState jobState) {

        try {

            var clientState = commonConcerns.prepareClientCall(Context.ROOT);
            var client = clientState.configureClient(storageClient);

            var storageKey = ConfigHelpers.readString("job config", jobState.jobConfig.getPropertiesMap(), ConfigKeys.RESULT_STORAGE_LOCATION);
            var storagePath = ConfigHelpers.readString("job config", jobState.jobConfig.getPropertiesMap(), ConfigKeys.RESULT_STORAGE_PATH);
            var format = ConfigHelpers.readString("job config", jobState.jobConfig.getPropertiesMap(), ConfigKeys.RESULT_FORMAT);

            var request = StorageReadRequest.newBuilder()
                    .setTenant(jobState.tenant)
                    .setStorageKey(storageKey)
                    .setStoragePath(storagePath)
                    .build();

            var jobResultFile = client.readSmallFile(request);
            var jobResult = configParser.parseConfig(jobResultFile.getContent().toByteArray(), ConfigFormat.valueOf(format), JobResult.class);

            var newState = jobState.clone();
            newState.runtimeResult = jobResult;
            newState.tracStatus = JobProcessorHelpers.executorFailed(jobState) ? JobStatusCode.FAILED : JobStatusCode.FINISHING;
            newState.cacheStatus = CacheStatus.RESULTS_RECEIVED;

            return newState;
        }
        catch (ETrac e) {

            // Failed to retrieve or decode the result from the runtime
            // Store the error state and handle as part of the result processing

            // TODO: It may be possible to retry for some error conditions

            var shortMessage = e instanceof ETracPublic
                    ? e.getMessage().lines().findFirst().orElse("No details available")
                    : "No details available";

            log.error("Failed to decode job result: [{}] {}", jobState.jobKey, shortMessage, e);

            return resultsInvalid(jobState, shortMessage);
        }
        catch (StatusRuntimeException e) {

            // Errors that can be retried are handled by the job manager
            var code = e.getStatus().getCode();

            if (code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED)
                throw e;

            log.error("Failed to read job result: [{}] {}", jobState.jobKey, e.getMessage(), e);

            return resultsInvalid(jobState, "No details available");
        }
    }

    private JobState resultsInvalid(JobState jobState, String message) {

        var newState = jobState.clone();
        newState.tracStatus = JobStatusCode.FAILED;
        newState.cacheStatus = CacheStatus.RESULTS_INVALID;

        // If the executor reported a failure, its message explains the job failure better than the missing result
        if (!JobProcessorHelpers.executorFailed(jobState) || jobState.statusMessage == null || jobState.statusMessage.isEmpty())
            newState.statusMessage = message;

        return newState;
    }

    public JobState saveResultMetadata(JobState jobState) {

        var newState = jobState.clone();

        lifecycle.processJobResult(newState);
        lifecycle.saveJobResult(newState);

        newState.cacheStatus = CacheStatus.RESULTS_SAVED;

        return newState;
    }

    public JobState cleanUpJob(JobState jobState) {

        // TODO: Handle errors decoding the executor state, in stronglyTypeState()
        // This could happen if e.g. the platform configuration is changed with a new executor
        // Probably the job should be failed and removed from the cache

        if (jobState.executorState != null) {

            var jobExecutor = stronglyTypedExecutor();
            var executorState = stronglyTypedState(jobExecutor, jobState.executorState);

            jobExecutor.deleteJob(executorState);
        }
        else {

            log.warn("Job could not be cleaned up: [{}] Executor state is not available", jobState.jobKey);
            log.warn("There may be an orphaned task in the executor");
        }

        var newState = jobState.clone();
        newState.cacheStatus = CacheStatus.READY_TO_REMOVE;
        newState.executorState = null;
        newState.runtimeStatus = null;
        newState.runtimeResult = null;

        return newState;
    }

    public JobState scheduleRemoval(JobState jobState) {

        var newState = jobState.clone();
        newState.cacheStatus = CacheStatus.REMOVAL_SCHEDULED;

        return newState;
    }

    public JobState handleProcessingFailed(JobState jobState, String errorMessage) {

        var newState = jobState.clone();
        newState.tracStatus = JobStatusCode.FAILED;
        newState.statusMessage = errorMessage;

        // Record the processing error without the runtime result, processing that result is what failed
        newState.runtimeResult = null;

        lifecycle.processJobResult(newState);
        lifecycle.saveJobResult(newState);

        newState.cacheStatus = newState.executorState != null
                ? CacheStatus.READY_FOR_CLEANUP
                : CacheStatus.READY_TO_REMOVE;

        return newState;
    }

    @SuppressWarnings("unchecked")
    private <TState extends Serializable>
    IJobExecutor<TState> stronglyTypedExecutor() {
        return (IJobExecutor<TState>) executor;
    }

    @SuppressWarnings("unchecked")
    private <TState extends Serializable>
    TState stronglyTypedState(IJobExecutor<TState> executor, Object executorState) {

        var stateClass = executor.stateClass();

        if (executorState == null)
            throw new ETracInternal("Invalid job state: null");

        if (!stateClass.isInstance(executorState)) {

            String message = String.format(
                    "Invalid job state: Expected [%s], got [%s]",
                    stateClass.getName(), executorState.getClass().getName());

            throw new ETracInternal(message);
        }

        return (TState) executorState;
    }
}
