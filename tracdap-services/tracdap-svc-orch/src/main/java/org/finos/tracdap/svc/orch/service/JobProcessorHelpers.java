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
import org.finos.tracdap.api.internal.InternalMetadataApiGrpc;
import org.finos.tracdap.common.config.*;
import org.finos.tracdap.common.exception.EConsistencyValidation;
import org.finos.tracdap.common.exception.EJobResult;
import org.finos.tracdap.common.exception.EUnexpected;
import org.finos.tracdap.common.metadata.MetadataBundle;
import org.finos.tracdap.common.metadata.MetadataCodec;
import org.finos.tracdap.common.metadata.MetadataConstants;
import org.finos.tracdap.common.metadata.MetadataUtil;
import org.finos.tracdap.common.metadata.ResourceBundle;
import org.finos.tracdap.common.middleware.GrpcClientState;
import org.finos.tracdap.common.middleware.GrpcConcern;
import org.finos.tracdap.common.plugin.PluginRegistry;
import org.finos.tracdap.common.service.TenantConfigManager;
import org.finos.tracdap.common.validation.Validator;
import org.finos.tracdap.config.*;
import org.finos.tracdap.metadata.*;
import org.finos.tracdap.svc.orch.jobs.JobLogic;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.AbstractStub;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.finos.tracdap.common.metadata.MetadataCodec.encodeValue;
import static org.finos.tracdap.common.metadata.MetadataConstants.*;


public class JobProcessorHelpers {

    public static final String RESULT_PATH_TEMPLATE = "%d/%s/%s/trac_job_result.json";
    public static final String PROGRESS_PATH_TEMPLATE = "%d/%s/%s/trac_job_progress.json";
    public static final String CAPTURE_MAX_SIZE_CONFIG_KEY = "captureMaxSize";

    static final int ERROR_MESSAGE_MAX_BYTES = 4000;
    static final String ERROR_MESSAGE_TRUNCATED = "… (truncated)";

    static final int JOB_TAG_WRITE_ATTEMPTS = 3;

    // Model types the platform can import, import models run only in local dev mode
    private static final Set<ModelType> IMPORTABLE_MODEL_TYPES = EnumSet.of(
            ModelType.STANDARD_MODEL,
            ModelType.DATA_EXPORT_MODEL);

    private final Logger log = LoggerFactory.getLogger(JobProcessorHelpers.class);

    private final InternalMetadataApiGrpc.InternalMetadataApiBlockingStub metaClient;
    private final GrpcConcern commonConcerns;

    private final TenantConfigManager tenantState;

    private final ConfigManager configManager;
    private final Validator validator = new Validator();

    private final String captureSizeLimit;


    public JobProcessorHelpers(
            PluginConfig executorConfig,
            TenantConfigManager tenantState,
            GrpcConcern commonConcerns,
            PluginRegistry registry) {

        this.captureSizeLimit = executorConfig.getPropertiesOrDefault(CAPTURE_MAX_SIZE_CONFIG_KEY, null);
        this.tenantState = tenantState;
        this.commonConcerns = commonConcerns;

        this.metaClient = registry.getSingleton(InternalMetadataApiGrpc.InternalMetadataApiBlockingStub.class);
        this.configManager = registry.getSingleton(ConfigManager.class);
    }

    JobState loadMetadata(JobState jobState) {

        var jobLogic = JobLogic.forJobType(jobState.jobType);
        var selectors = new ArrayList<>(jobLogic.requiredMetadata(jobState.definition));

        if (jobState.definition.hasContext())
            selectors.add(jobState.definition.getContext());

        if (jobState.definition.hasTemplate())
            selectors.add(jobState.definition.getTemplate());

        if (selectors.isEmpty()) {
            log.info("No additional metadata required");
            jobState.metadata = MetadataBundle.empty();
            return jobState;
        }

        return loadMetadata(jobState, selectors);
    }

    private JobState loadMetadata(JobState jobState, List<TagSelector> selectors) {

        log.info("Loading additional required metadata...");

        var orderedKeys = new ArrayList<String>(selectors.size());
        var orderedSelectors = new ArrayList<TagSelector>(selectors.size());

        for (var selector : selectors) {
            orderedKeys.add(MetadataUtil.objectKey(selector));
            orderedSelectors.add(selector);
        }

        var batchRequest = MetadataBatchRequest.newBuilder()
                .setTenant(jobState.tenant)
                .addAllSelector(orderedSelectors)
                .build();

        var client = configureClient(metaClient, jobState);
        var batchResponse = client.readBatch(batchRequest);

        return loadMetadataResponse(jobState, orderedKeys, batchResponse);
    }

    private JobState loadMetadataResponse(
            JobState jobState, List<String> orderedKeys,
            MetadataBatchResponse batchResponse) {

        if (batchResponse.getTagCount() != orderedKeys.size())
            throw new EUnexpected();

        var objectMapping = new HashMap<String, TagHeader>(orderedKeys.size());
        var objects = new HashMap<String, ObjectDefinition>(orderedKeys.size());
        var tags = new HashMap<String, Tag>(orderedKeys.size());

        for (var i = 0; i < orderedKeys.size(); i++) {

            var orderedKey = orderedKeys.get(i);
            var orderedTag = batchResponse.getTag(i);

            var objectKey = MetadataUtil.objectKey(orderedTag.getHeader());
            var object_ = orderedTag.getDefinition();
            var tag = orderedTag.toBuilder().clearDefinition().build();

            objectMapping.put(orderedKey, tag.getHeader());
            objects.put(objectKey, object_);
            tags.put(objectKey, tag);
        }

        if (jobState.metadata == null)
            jobState.metadata = new MetadataBundle(objectMapping, objects, tags);
        else
            jobState.metadata.addToBundle(objectMapping, objects, tags);

        var dependencies = loadMetadataDependencies(batchResponse.getTagList());

        var missingDependencies = dependencies.stream()
                .filter(selector -> !jobState.metadata.hasObject(selector))
                .collect(Collectors.toList());

        if (!missingDependencies.isEmpty())
            return loadMetadata(jobState, missingDependencies);

        return jobState;
    }

    private List<TagSelector> loadMetadataDependencies(List<Tag> tags) {

        var dependencies = new ArrayList<TagSelector>();

        for (var tag : tags) {

            var obj = tag.getDefinition();

            if (obj.getObjectType() == ObjectType.DATA) {

                var dataDef = obj.getData();
                dependencies.add(dataDef.getStorageId());

                if (dataDef.hasSchemaId())
                    dependencies.add(dataDef.getSchemaId());
            }

            else if (obj.getObjectType() == ObjectType.FILE) {

                var fileDef = obj.getFile();
                dependencies.add(fileDef.getStorageId());
            }
        }

        return dependencies;
    }

    public JobState loadResources(JobState jobState) {

        var resourceNames = new ArrayList<String>();

        // Universal handling for system resources
        // Job logic does not reference the tenant config
        var tenantConfig = tenantState.getTenantConfig(jobState.tenant);

        // Always require the default storage resource
        if (tenantConfig.containsProperties(ConfigKeys.STORAGE_DEFAULT_LOCATION)) {
            var defaultStorage = tenantConfig.getPropertiesOrThrow(ConfigKeys.STORAGE_DEFAULT_LOCATION);
            resourceNames.add(defaultStorage);
        }

        // Always require system resources
        for (var resourceName : tenantConfig.getResourcesMap().keySet()) {
            if (resourceName.startsWith(ConfigKeys.TRAC_PREFIX)) {
                resourceNames.add(resourceName);
            }
        }

        // Include all resources explicitly required for the job
        var jobLogic = JobLogic.forJobType(jobState.jobType);
        var jobResources = jobLogic.requiredResources(jobState.definition, jobState.metadata);

        resourceNames.addAll(jobResources);

        // Assemble all the required resources (ensures they are available)
        var resources = new HashMap<String, ResourceDefinition>();

        for (var resourceName : resourceNames) {
            if (tenantConfig.containsResources(resourceName))
                resources.put(resourceName, tenantConfig.getResourcesOrThrow(resourceName));
            else {
                var message = String.format("Required resource [%s] not available", resourceName);
                log.error(message);
                throw new EConsistencyValidation(message);
            }
        }

        jobState.resources = new ResourceBundle(resources);

        return jobState;
    }

    JobState applyTransform(JobState jobState) {

        var jobLogic = JobLogic.forJobType(jobState.jobType);

        var updatedDefinition = jobLogic.applyJobTransform(jobState.definition, jobState.metadata, jobState.resources);
        var updatedMetadata = jobLogic.applyMetadataTransform(updatedDefinition, jobState.metadata, jobState.resources);

        jobState.definition = updatedDefinition;
        jobState.metadata = updatedMetadata;

        return jobState;
    }

    JobState saveJobDefinition(JobState jobState) {

        var client = configureClient(metaClient, jobState);

        // Preallocate result ID - needed as part of job definition

        var resultIdRequest = MetadataWriteRequest.newBuilder()
                .setTenant(jobState.tenant)
                .setObjectType(ObjectType.RESULT)
                .build();

        // Use version 1 of the RESULT ID (preallocated version is 0)
        var resultPreallocated = client.preallocateId(resultIdRequest);
        var resultId = MetadataUtil.nextObjectVersion(resultPreallocated, Instant.now());

        jobState.resultId = resultId;
        jobState.definition = jobState.definition.toBuilder()
                .setResultId(MetadataUtil.selectorFor(resultId))
                .build();

        // Save job definition

        var jobObj = ObjectDefinition.newBuilder()
                .setObjectType(ObjectType.JOB)
                .setJob(jobState.definition)
                .build();

        var userJobAttrs = jobState.jobRequest.getJobAttrsList();

        var initialStatusAttr = TagUpdate.newBuilder()
                .setAttrName(TRAC_JOB_STATUS_ATTR)
                .setValue(MetadataCodec.encodeValue(jobState.tracStatus.name()))
                .build();

        var jobWriteReq = MetadataWriteRequest.newBuilder()
                .setTenant(jobState.tenant)
                .setObjectType(ObjectType.JOB)
                .setDefinition(jobObj)
                .addAllTagUpdates(userJobAttrs)
                .addTagUpdates(initialStatusAttr)
                .build();

        jobState.jobId = client.createObject(jobWriteReq);
        jobState.jobKey = MetadataUtil.objectKey(jobState.jobId);

        // The job's own tag goes to the runtime, so models can see the attributes it was created with

        var jobTagRequest = MetadataReadRequest.newBuilder()
                .setTenant(jobState.tenant)
                .setSelector(MetadataUtil.selectorFor(jobState.jobId))
                .build();

        var jobTag = client.readObject(jobTagRequest).toBuilder()
                .clearDefinition()
                .build();

        jobState.metadata.addToBundle(Map.of(), Map.of(), Map.of(jobState.jobKey, jobTag));

        return jobState;
    }

    JobState preallocateObjectIds(JobState jobState) {

        var batchRequest = MetadataWriteBatchRequest.newBuilder().setTenant(jobState.tenant);

        // IDs required for the job log file
        batchRequest.addPreallocateIds(preallocate(ObjectType.FILE));
        batchRequest.addPreallocateIds(preallocate(ObjectType.STORAGE));

        // Add required IDs based on the job type
        var jobLogic = JobLogic.forJobType(jobState.jobType);
        var requiredIds = jobLogic.expectedOutputs(jobState.definition, jobState.metadata);

        for (var requirement : requiredIds.entrySet()) {

            var objectType = requirement.getKey();
            var count = requirement.getValue();

            for (var i = 0; i < count; i++) {
                var request = MetadataWriteRequest.newBuilder().setObjectType(objectType);
                batchRequest.addPreallocateIds(request);
            }
        }

        // Allocate all the IDs in a single batch
        var metadataClient = configureClient(metaClient, jobState);
        var batchResponse = metadataClient.writeBatch(batchRequest.build());

        jobState.preallocatedIds = batchResponse.getPreallocateIdsList();

        return jobState;
    }

    private MetadataWriteRequest.Builder preallocate(ObjectType objectType) {
        return MetadataWriteRequest.newBuilder().setObjectType(objectType);
    }

    JobState buildJobConfig(JobState jobState) {

        var tenantConfig = tenantState.getTenantConfig(jobState.tenant);

        var definition = jobState.definition;
        var objectMapping = new HashMap<>(jobState.metadata.getObjectMapping());
        var objects = new HashMap<>(jobState.metadata.getObjects());
        var tags = new HashMap<>(jobState.metadata.getTags());

        // The job context and template are recorded by the platform, the runtime does not see them

        if (definition.hasContext()) {

            var contextKey = MetadataUtil.objectKey(definition.getContext());
            objectMapping.remove(contextKey);
            objects.remove(contextKey);
            tags.remove(contextKey);

            definition = definition.toBuilder().clearContext().clearContextPart().build();
        }

        if (definition.hasTemplate()) {

            var templateKey = MetadataUtil.objectKey(definition.getTemplate());
            objectMapping.remove(templateKey);
            objects.remove(templateKey);
            tags.remove(templateKey);

            definition = definition.toBuilder().clearTemplate().build();
        }

        // The job's tag is sent without the context or template, or the status it had when the job was created

        if (tags.containsKey(jobState.jobKey)) {

            var jobTag = tags.get(jobState.jobKey).toBuilder()
                    .removeAttrs(TRAC_JOB_CONTEXT_ATTR)
                    .removeAttrs(TRAC_JOB_CONTEXT_VERSION_ATTR)
                    .removeAttrs(TRAC_JOB_CONTEXT_PART_ATTR)
                    .removeAttrs(TRAC_JOB_TEMPLATE_ATTR)
                    .removeAttrs(TRAC_JOB_TEMPLATE_VERSION_ATTR)
                    .removeAttrs(TRAC_JOB_STATUS_ATTR)
                    .build();

            tags.put(jobState.jobKey, jobTag);
        }

        var jobConfig = JobConfig.newBuilder()
                .setJobId(jobState.jobId)
                .setJob(definition)
                .putAllObjectMapping(objectMapping)
                .putAllObjects(objects)
                .putAllTags(tags)
                .setResultId(jobState.resultId)
                .addAllPreallocatedIds(jobState.preallocatedIds);

        var resultLocation = ConfigHelpers.readStringOrDefault(
                jobState.tenant, tenantConfig.getPropertiesMap(),
                ConfigKeys.RESULT_STORAGE_LOCATION,
                ConfigDefaults.RESULT_STORAGE_LOCATION);

        var resultPath = buildResultPath(jobState, RESULT_PATH_TEMPLATE);
        var progressPath = buildResultPath(jobState, PROGRESS_PATH_TEMPLATE);

        jobConfig.putProperties(ConfigKeys.RESULT_ENABLED, Boolean.TRUE.toString());
        jobConfig.putProperties(ConfigKeys.RESULT_LOGS_ENABLED, Boolean.TRUE.toString());
        jobConfig.putProperties(ConfigKeys.RESULT_STORAGE_LOCATION, resultLocation);
        jobConfig.putProperties(ConfigKeys.RESULT_STORAGE_PATH, resultPath);
        jobConfig.putProperties(ConfigKeys.RESULT_FORMAT, ConfigFormat.JSON.toString());
        jobConfig.putProperties(ConfigKeys.RESULT_PROGRESS_PATH, progressPath);

        var sysConfig = RuntimeConfig.newBuilder();
        sysConfig.putAllProperties(tenantConfig.getPropertiesMap());

        // The capture size limit is set per platform, tenants cannot override it
        if (captureSizeLimit != null)
            sysConfig.putProperties(ConfigKeys.RUNTIME_LIMIT_CAPTURE_SIZE, captureSizeLimit);
        sysConfig.putAllResources(jobState.resources.getResources());

        var newState = jobState.clone();
        newState.sysConfig = sysConfig.build();
        newState.jobConfig = jobConfig.build();

        return newState;
    }

    private String buildResultPath(JobState jobState, String pathTemplate) {

        var jobTimestamp = MetadataCodec.decodeDatetime(jobState.jobId.getObjectTimestamp());

        return String.format(
                pathTemplate,
                jobTimestamp.getYear(),
                MetadataCodec.ISO_DATE_FORMAT.format(jobTimestamp.toLocalDate()),
                jobState.jobKey);
    }

    public RuntimeConfig translateSecrets(RuntimeConfig sysConfig, String tenant) {

        var resourceNames = new ArrayList<>(sysConfig.getResourcesMap().keySet());
        var translatedConfig = sysConfig.toBuilder();

        for (var resourceName : resourceNames) {
            var originalResource =  sysConfig.getResourcesOrThrow(resourceName);
            var translatedResource = translateResourceSecrets(resourceName, originalResource, tenant);
            translatedConfig.putResources(resourceName, translatedResource);
        }

        return translatedConfig.build();
    }

    private ResourceDefinition translateResourceSecrets(String resourceName, ResourceDefinition resource, String tenant) {

        var translated = resource.toBuilder();

        var tenantScope = String.format("/%s/%s/", ConfigKeys.TENANT_SCOPE, tenant);

        for (var secretEntry : translated.getSecretsMap().entrySet()) {

            var propertyName = secretEntry.getKey();
            var secretAlias = secretEntry.getValue();

            // Secret loader will not load the secret if the alias is not valid
            // This handling provides more meaningful errors
            if (secretAlias.isBlank() || !secretAlias.startsWith(tenantScope)) {

                var message = String.format("Resource configuration for [%s] is not valid", resourceName);
                var detail = String.format("Inconsistent secret alias for [%s]", propertyName);

                log.error("{}: {}", message, detail);
                throw new EConsistencyValidation(message);
            }

            var secret = configManager.loadPassword(secretAlias);

            translated.putProperties(propertyName, secret);
        }

        translated.clearSecrets();

        return translated.build();
    }


    void processJobResult(JobState jobState) {

        if (jobState.runtimeResult == null) {
            processMissingResult(jobState);
            return;
        }

        var runtimeStatus = jobState.runtimeResult.getResult().getStatusCode();

        if (runtimeStatus != JobStatusCode.SUCCEEDED || executorFailed(jobState)) {

            try {
                processFailedResult(jobState);
            }
            catch (Exception e) {

                // The job's own error is more useful than an error processing its result
                log.error("Failed to process the result of a failed job, the job log will not be available: [{}]", jobState.jobKey, e);

                jobState.statusMessage = failedResultMessage(jobState);
                processMissingResult(jobState);
            }

            return;
        }

        processSucceededResult(jobState);
    }

    static boolean executorFailed(JobState jobState) {

        // Any executor status except SUCCEEDED and FINISHING is a failure, including a status that could not be determined
        if (jobState.runtimeStatus == null)
            return false;

        var executorStatus = jobState.runtimeStatus.getStatusCode();

        return executorStatus != JobStatusCode.SUCCEEDED && executorStatus != JobStatusCode.FINISHING;
    }

    private void processMissingResult(JobState jobState) {

        var result = ResultDefinition.newBuilder().setJobId(MetadataUtil.selectorFor(jobState.jobId));

        if (jobState.tracStatus == JobStatusCode.FAILED || jobState.tracStatus == JobStatusCode.CANCELLED)
            result.setStatusCode(jobState.tracStatus);
        else
            result.setStatusCode(JobStatusCode.FAILED);

        if (jobState.statusMessage != null && !jobState.statusMessage.isEmpty())
            result.setStatusMessage(jobState.statusMessage);
        else
            result.setStatusMessage("No details available");

        var jobResult = JobResult.newBuilder()
                .setJobId(jobState.jobId)
                .setResultId(jobState.resultId)
                .setResult(result);

        jobState.jobResult = jobResult.build();
        jobState.tracStatus = jobResult.getResult().getStatusCode();
    }

    private void processFailedResult(JobState jobState) {

        var runtimeResult = jobState.runtimeResult;

        validator.validateFixedObject(runtimeResult);

        var resultIds = buildResultLookup(runtimeResult);

        var statusCode = runtimeResult.getResult().getStatusCode() == JobStatusCode.CANCELLED
                ? JobStatusCode.CANCELLED
                : JobStatusCode.FAILED;

        var failedResult = runtimeResult.toBuilder();
        failedResult.getResultBuilder()
                .setStatusCode(statusCode)
                .setStatusMessage(failedResultMessage(jobState))
                .clearOutputs()
                .clearPlacements();

        // Outputs of a failed job are not registered, only the result and the job log
        var finalResult = addCommonOutputs(JobResult.newBuilder().build(), failedResult.build(), resultIds, jobState);

        jobState.jobResult = finalResult;
        jobState.tracStatus = finalResult.getResult().getStatusCode();
        jobState.statusMessage = finalResult.getResult().getStatusMessage();
    }

    private String failedResultMessage(JobState jobState) {

        var runtimeResult = jobState.runtimeResult.getResult();

        // A runtime result that reports success with a failed executor has no failure message of its own
        if (runtimeResult.getStatusCode() != JobStatusCode.SUCCEEDED && !runtimeResult.getStatusMessage().isEmpty())
            return runtimeResult.getStatusMessage();

        if (jobState.statusMessage != null && !jobState.statusMessage.isEmpty())
            return jobState.statusMessage;

        return "No details available";
    }

    private void processSucceededResult(JobState jobState) {

        // A result is available and ready to be processed
        var runtimeResult = jobState.runtimeResult;

        // Apply validation to the runtime result - partially consistent results will be rejected
        // This is safest, but has the potential to lose useful error info in some cases
        validator.validateFixedObject(runtimeResult);

        if (jobState.jobType == JobType.IMPORT_MODEL)
            checkImportableModelTypes(runtimeResult);

        var resultIds = buildResultLookup(runtimeResult);

        var jobLogic = JobLogic.forJobType(jobState.jobType);
        var jobResult = jobLogic.processResult(jobState.jobConfig, runtimeResult, resultIds);

        var finalResult = addCommonOutputs(jobResult, runtimeResult, resultIds, jobState);

        // Unexpected outputs from the runtime will not be consumed by the results processing logic
        // So long as all the expected outputs are available, treat this as a warning
        if (finalResult.getObjectIdsCount() < runtimeResult.getObjectIdsCount() ||
            finalResult.getObjectsCount() < runtimeResult.getObjectsCount() ||
            finalResult.getAttrsCount() < runtimeResult.getAttrsCount()) {

            log.warn("Job result included unexpected outputs, which have been ignored [{}]", jobState.jobKey);
        }

        jobState.jobResult = finalResult;

        // Copy final result status to the job state (used for status polling in the orchestrator API)
        jobState.tracStatus = finalResult.getResult().getStatusCode();
        jobState.statusMessage = finalResult.getResult().getStatusMessage();
    }

    private JobResult addCommonOutputs(
            JobResult jobResult, JobResult runtimeResult,
            Map<String, TagHeader> resultIds, JobState jobState) {

        var resultDef = runtimeResult.getResult().toBuilder();

        // If status is not a completed status, set status to failed

        if (resultDef.getStatusCode() != JobStatusCode.SUCCEEDED &&
            resultDef.getStatusCode() != JobStatusCode.FAILED &&
            resultDef.getStatusCode() != JobStatusCode.CANCELLED) {

            resultDef.setStatusCode(JobStatusCode.FAILED);

            if (jobState.statusMessage != null && !jobState.statusMessage.isEmpty())
                resultDef.setStatusMessage(jobState.statusMessage);
            else
                resultDef.setStatusMessage("No details available");
        }

        // Include the main RESULT object

        var finalResult = jobResult.toBuilder()
                .setResultId(runtimeResult.getResultId())
                .setResult(resultDef);

        // Add FILE and STORAGE objects for the job log

        if (!finalResult.getResult().getLogFileId().getObjectId().isBlank()) {

            var logFileSelector = runtimeResult.getResult().getLogFileId();
            var logFileId = resultIds.get(logFileSelector.getObjectId());
            var logFileKey = logFileId != null ? MetadataUtil.objectKey(logFileId) : null;

            checkResultAvailable(logFileSelector, logFileKey, runtimeResult);

            var logFileDef = runtimeResult.getObjectsOrThrow(logFileKey);

            var logStorageSelector = logFileDef.getFile().getStorageId();
            var logStorageId = resultIds.get(logStorageSelector.getObjectId());
            var logStorageKey = logStorageId != null ? MetadataUtil.objectKey(logStorageId) : null;

            checkResultAvailable(logStorageSelector, logStorageKey, runtimeResult);

            var logStorageDef = runtimeResult.getObjectsOrThrow(logStorageKey);

            finalResult.addObjectIds(logFileId);
            finalResult.addObjectIds(logStorageId);
            finalResult.putObjects(logFileKey, logFileDef);
            finalResult.putObjects(logStorageKey, logStorageDef);
        }

        // Include controlled job attrs on all outputs

        for (var objectId : finalResult.getObjectIdsList()) {

            var objectKey = MetadataUtil.objectKey(objectId);

            var attrs = finalResult
                    .getAttrsOrDefault(objectKey, JobResultAttrs.getDefaultInstance())
                    .toBuilder();

            attrs.addAttrs(TagUpdate.newBuilder()
                    .setAttrName(TRAC_UPDATE_JOB)
                    .setValue(MetadataCodec.encodeValue(jobState.jobKey)));

            attrs.addAttrs(TagUpdate.newBuilder()
                    .setAttrName(TRAC_JOB_TYPE_ATTR)
                    .setValue(MetadataCodec.encodeValue(jobState.jobType.name())));

            if (jobState.definition != null && jobState.definition.hasContext()) {

                var context = jobState.definition.getContext();

                attrs.addAttrs(TagUpdate.newBuilder()
                        .setAttrName(TRAC_JOB_CONTEXT_ATTR)
                        .setValue(MetadataCodec.encodeValue(context.getObjectId())));

                attrs.addAttrs(TagUpdate.newBuilder()
                        .setAttrName(TRAC_JOB_CONTEXT_VERSION_ATTR)
                        .setValue(MetadataCodec.encodeValue(context.getObjectVersion())));

                if (jobState.definition.hasContextPart()) {
                    attrs.addAttrs(TagUpdate.newBuilder()
                            .setAttrName(TRAC_JOB_CONTEXT_PART_ATTR)
                            .setValue(MetadataCodec.encodeValue(jobState.definition.getContextPart())));
                }
            }

            if (jobState.definition != null && jobState.definition.hasTemplate()) {

                var template = jobState.definition.getTemplate();

                attrs.addAttrs(TagUpdate.newBuilder()
                        .setAttrName(TRAC_JOB_TEMPLATE_ATTR)
                        .setValue(MetadataCodec.encodeValue(template.getObjectId())));

                attrs.addAttrs(TagUpdate.newBuilder()
                        .setAttrName(TRAC_JOB_TEMPLATE_VERSION_ATTR)
                        .setValue(MetadataCodec.encodeValue(template.getObjectVersion())));
            }

            if (objectId.getObjectVersion() == MetadataConstants.OBJECT_FIRST_VERSION) {

                attrs.addAttrs(TagUpdate.newBuilder()
                        .setAttrName(TRAC_CREATE_JOB)
                        .setValue(MetadataCodec.encodeValue(jobState.jobKey)));
            }

            finalResult.putAttrs(objectKey, attrs.build());
        }

        return finalResult.build();
    }

    private void checkResultAvailable(TagSelector selector, String outputKey, JobResult jobResult) {

        var displayKey = MetadataUtil.objectKey(selector);

        if (outputKey == null)
            throw new EJobResult(String.format("Missing object ID in job result: [%s]", displayKey));

        if (!jobResult.containsObjects(outputKey))
            throw new EJobResult(String.format("Missing definition in job result: [%s]", displayKey));
    }

    private Map<String, TagHeader> buildResultLookup(JobResult jobResult) {

        var duplicates = new HashSet<String>();

        var resultLookup = jobResult
                .getObjectIdsList().stream()
                .collect(Collectors.toMap(TagHeader::getObjectId, Function.identity(),
                (id1, id2) -> { duplicates.add(MetadataUtil.objectKey(id2)); return id1; }));

        if (!duplicates.isEmpty()) {

            if (duplicates.size() == 1) {
                var duplicateKey = duplicates.stream().findAny().get();
                throw new EJobResult(String.format("Duplicate object ID in job result: [%s]", duplicateKey));
            }
            else {
                throw new EJobResult(String.format("Job result contains %d duplicate object IDs", duplicates.size()));
            }
        }

        return resultLookup;
    }

    private void checkImportableModelTypes(JobResult runtimeResult) {

        for (var resultObject : runtimeResult.getObjectsMap().values()) {

            if (resultObject.getObjectType() != ObjectType.MODEL)
                continue;

            var modelType = resultObject.getModel().getModelType();

            if (!IMPORTABLE_MODEL_TYPES.contains(modelType)) {

                var message = String.format(
                        "Model type [%s] cannot be imported on the platform (allowed types are %s)",
                        modelType, IMPORTABLE_MODEL_TYPES);

                throw new EJobResult(message);
            }
        }
    }

    void saveJobResult(JobState jobState) {

        var jobResult = jobState.jobResult;

        // Lookup for preallocated IDs, used to decide which objects are new and which are pre-alloc
        var preallocatedIds = jobState.jobConfig.getPreallocatedIdsList().stream()
                .map(TagHeader::getObjectId)
                .collect(Collectors.toSet());

        // Collect metadata updates to send in a single batch
        var preallocated = new ArrayList<MetadataWriteRequest>();
        var newObjects = new ArrayList<MetadataWriteRequest>();
        var newVersions = new ArrayList<MetadataWriteRequest>();

        // Update tags on the original job object
        var jobAttrs = jobAttrs(jobResult.getResult());

        // Create the result object
        var resultObj = ObjectDefinition.newBuilder()
                .setObjectType(ObjectType.RESULT)
                .setResult(jobResult.getResult());

        var resultWriteReq = MetadataWriteRequest.newBuilder()
                .setObjectType(ObjectType.RESULT)
                .setPriorVersion(MetadataUtil.preallocated(jobResult.getResultId()))
                .setDefinition(resultObj)
                .build();

        // RESULT is always preallocated
        preallocated.add(resultWriteReq);

        // Add the individual objects created by the job
        for (var objectId : jobResult.getObjectIdsList()) {

            var objectKey = MetadataUtil.objectKey(objectId);

            if (!jobResult.containsObjects(objectKey))
                throw new EJobResult(String.format("Missing definition in job result: [%s]", objectKey));

            var definition = jobResult.getObjectsOrThrow(objectKey);

            var writeRequest = MetadataWriteRequest.newBuilder()
                    .setObjectType(objectId.getObjectType())
                    .setDefinition(definition);

            if (jobResult.containsAttrs(objectKey)) {
                var attrs = jobResult.getAttrsOrThrow(objectKey);
                writeRequest.addAllTagUpdates(attrs.getAttrsList());
            }

            if (preallocatedIds.contains(objectId.getObjectId())) {
                writeRequest.setPriorVersion(MetadataUtil.preallocated(objectId));
                preallocated.add(writeRequest.build());
            }
            else if (objectId.getObjectVersion() > MetadataConstants.OBJECT_FIRST_VERSION) {
                writeRequest.setPriorVersion(MetadataUtil.priorVersion(objectId));
                newVersions.add(writeRequest.build());
            }
            else {
                newObjects.add(writeRequest.build());
            }
        }

        // Send metadata updates as a single batch
        var metadataClient = configureClient(metaClient, jobState);

        var batchResponse = writeJobTag(jobState, priorJobId -> {

            var jobWriteReq = MetadataWriteRequest.newBuilder()
                    .setObjectType(ObjectType.JOB)
                    .setPriorVersion(MetadataUtil.selectorFor(priorJobId))
                    .addAllTagUpdates(jobAttrs)
                    .build();

            var batchRequest = MetadataWriteBatchRequest.newBuilder()
                    .setTenant(jobState.tenant)
                    .addAllCreatePreallocatedObjects(preallocated)
                    .addAllCreateObjects(newObjects)
                    .addAllUpdateObjects(newVersions)
                    .addUpdateTags(jobWriteReq)
                    .build();

            return metadataClient.writeBatch(batchRequest);
        });

        log.info("RESULT SAVED: {} object(s) created, {} object(s) updated, {} tag(s) updated",
                batchResponse.getCreateObjectsCount() + batchResponse.getCreatePreallocatedObjectsCount(),
                batchResponse.getUpdateObjectsCount(),
                batchResponse.getUpdateTagsCount());
    }

    // The orchestrator only writes its own trac_job_* attributes on the job, so they can be resent over a newer tag
    // Tag writes from other clients are kept, a stale refusal for any other reason is not retried

    <TResult> TResult writeJobTag(JobState jobState, Function<TagHeader, TResult> write) {

        var priorJobId = jobState.jobId;

        for (var attempt = 1; ; attempt++) {

            try {
                return write.apply(priorJobId);
            }
            catch (StatusRuntimeException error) {

                if (error.getStatus().getCode() != Status.Code.ALREADY_EXISTS || attempt >= JOB_TAG_WRITE_ATTEMPTS)
                    throw error;

                var latestJobId = readLatestJobTag(jobState);

                if (latestJobId.getTagVersion() <= priorJobId.getTagVersion())
                    throw error;

                log.warn("Job tag has a newer version: [{}] retrying from tag version {} (attempt {} of {})",
                        jobState.jobKey, latestJobId.getTagVersion(), attempt + 1, JOB_TAG_WRITE_ATTEMPTS);

                priorJobId = latestJobId;
            }
        }
    }

    private TagHeader readLatestJobTag(JobState jobState) {

        var readRequest = MetadataReadRequest.newBuilder()
                .setTenant(jobState.tenant)
                .setSelector(MetadataUtil.selectorFor(jobState.jobId, false, true))
                .build();

        var client = configureClient(metaClient, jobState);

        return client.readObject(readRequest).getHeader();
    }

    JobStatus getStatusFromMetadata(String tenant, TagSelector jobSelector, GrpcClientState clientState) {

        var readRequest = MetadataReadRequest.newBuilder()
                .setTenant(tenant)
                .setSelector(jobSelector)
                .build();

        var client = clientState.configureClient(metaClient);
        var jobTag = client.readObject(readRequest);

        var status = JobStatus.newBuilder()
                .setJobId(jobTag.getHeader());

        var statusAttr = jobTag.getAttrsMap().get(TRAC_JOB_STATUS_ATTR);

        if (statusAttr != null) {

            var statusName = MetadataCodec.decodeStringValue(statusAttr);

            try {
                status.setStatusCode(JobStatusCode.valueOf(statusName));
            }
            catch (IllegalArgumentException e) {
                log.warn("Job [{}] has an unrecognised status [{}]", MetadataUtil.objectKey(jobTag.getHeader()), statusName);
            }
        }

        var errorAttr = jobTag.getAttrsMap().get(TRAC_JOB_ERROR_MESSAGE_ATTR);

        if (errorAttr != null)
            status.setStatusMessage(MetadataCodec.decodeStringValue(errorAttr));

        return status.build();
    }

    private List<TagUpdate> jobAttrs(ResultDefinition result) {

        if (result.getStatusCode() == JobStatusCode.SUCCEEDED) {

            return List.of(
                    TagUpdate.newBuilder()
                            .setAttrName(TRAC_JOB_STATUS_ATTR)
                            .setValue(encodeValue(result.getStatusCode().toString()))
                            .build());
        }
        else {

            return List.of(
                    TagUpdate.newBuilder()
                            .setAttrName(TRAC_JOB_STATUS_ATTR)
                            .setValue(encodeValue(result.getStatusCode().toString()))
                            .build(),
                    TagUpdate.newBuilder()
                            .setAttrName(TRAC_JOB_ERROR_MESSAGE_ATTR)
                            .setValue(encodeValue(truncateErrorMessage(result.getStatusMessage())))
                            .build());
        }
    }

    // The smallest metadata attribute column is varchar2(4000) bytes, on Oracle
    // The full message is kept in the RESULT object

    static String truncateErrorMessage(String message) {

        if (message.getBytes(StandardCharsets.UTF_8).length <= ERROR_MESSAGE_MAX_BYTES)
            return message;

        var maxBytes = ERROR_MESSAGE_MAX_BYTES - ERROR_MESSAGE_TRUNCATED.getBytes(StandardCharsets.UTF_8).length;
        var bytes = 0;
        var end = 0;

        while (end < message.length()) {

            var codePoint = message.codePointAt(end);
            var codePointBytes = new String(Character.toChars(codePoint)).getBytes(StandardCharsets.UTF_8).length;

            if (bytes + codePointBytes > maxBytes)
                break;

            bytes += codePointBytes;
            end += Character.charCount(codePoint);
        }

        return message.substring(0, end) + ERROR_MESSAGE_TRUNCATED;
    }

    <TStub extends AbstractStub<TStub>>
    TStub configureClient(TStub clientStub, JobState jobState) {

        if (jobState.clientConfig == null)
            jobState.clientConfig = jobState.clientState.restore(commonConcerns);

        return jobState.clientConfig.configureClient(clientStub);
    }
}
