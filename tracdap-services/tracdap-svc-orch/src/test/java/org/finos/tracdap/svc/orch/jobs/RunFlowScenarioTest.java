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

package org.finos.tracdap.svc.orch.jobs;

import org.finos.tracdap.api.*;
import org.finos.tracdap.common.metadata.MetadataCodec;
import org.finos.tracdap.common.metadata.MetadataConstants;
import org.finos.tracdap.common.metadata.MetadataUtil;
import org.finos.tracdap.metadata.*;
import org.finos.tracdap.metadata.RunFlowJob;
import org.finos.tracdap.svc.admin.TracAdminService;
import org.finos.tracdap.svc.data.TracDataService;
import org.finos.tracdap.svc.meta.TracMetadataService;
import org.finos.tracdap.svc.orch.TracOrchestratorService;
import org.finos.tracdap.test.flows.FlowScenario;
import org.finos.tracdap.test.helpers.GitHelpers;
import org.finos.tracdap.test.helpers.PlatformTest;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.ProtoUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Collectors;


/**
 * Run every scenario in the flow scenario catalogue on the platform, through the orchestrator
 * and the local executor, and check each against its expected.yaml and expected outputs.
 */
@Tag("integration")
@Tag("int-e2e")
public class RunFlowScenarioTest {

    private static final String TEST_TENANT = "ACME_CORP";
    private static final String E2E_CONFIG = "config/trac-e2e.yaml";
    private static final String E2E_TENANTS = "config/trac-e2e-tenants.yaml";
    private static final String MODEL_REPO = "TRAC_LOCAL_REPO";

    private static final String MODEL_LOG_LINE = "Scenario model [%s] ran";

    private static final String CONTEXT_SCENARIO = "chain";
    // Arguments for every input, parameter and (in a flow that declares its inputs) model; an optional input left out
    private static final List<String> TEMPLATE_SCENARIOS = List.of("declared_full", "type_only", "dynamic_optional");

    private static final Set<JobStatusCode> COMPLETED_STATES = Set.of(
            JobStatusCode.SUCCEEDED, JobStatusCode.FAILED, JobStatusCode.CANCELLED);

    @RegisterExtension
    public static final PlatformTest platform = PlatformTest.forConfig(E2E_CONFIG, List.of(E2E_TENANTS))
            .runDbDeploy(true)
            .runCacheDeploy(true)
            .addTenant(TEST_TENANT)
            .prepareLocalExecutor(true)
            .startService(TracMetadataService.class)
            .startService(TracDataService.class)
            .startService(TracOrchestratorService.class)
            .startService(TracAdminService.class)
            .build();

    private static final Map<String, TagHeader> importedModels = new ConcurrentHashMap<>();

    private static final io.grpc.Metadata.Key<TracErrorDetails> TRAC_ERROR_DETAILS_KEY = io.grpc.Metadata.Key.of(
            "trac-error-details-bin", ProtoUtils.metadataMarshaller(TracErrorDetails.getDefaultInstance()));

    static List<String> scenarios() {

        return FlowScenario.scenarioNames(FlowScenario.findTracRepoDir());
    }

    @ParameterizedTest
    @MethodSource("scenarios")
    @Timeout(value = 5, unit = TimeUnit.MINUTES)
    void scenario(String scenarioName) throws Exception {

        var scenario = FlowScenario.load(platform.tracRepoDir(), scenarioName);

        var flowId = createFlow(scenario);
        var models = importModels(scenario);
        var inputs = loadInputs(scenario);

        if (scenario.outcome() == FlowScenario.Outcome.REJECTED) {
            checkRejected(scenario, () -> runFlow(scenario, flowId, models, inputs, Map.of(), null));
            return;
        }

        var jobId = runFlow(scenario, flowId, models, inputs, Map.of(), null);
        var result = checkResult(scenario, jobId, 1);

        if (scenario.rerun())
            checkResult(scenario, runFlow(scenario, flowId, models, inputs, result.getOutputsMap(), null), 2);
    }

    @Test
    @Timeout(value = 5, unit = TimeUnit.MINUTES)
    void scenarioWithContext() throws Exception {

        var scenario = FlowScenario.load(platform.tracRepoDir(), CONTEXT_SCENARIO);

        var contextId = platform.metaClientBlocking().createObject(MetadataWriteRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setObjectType(ObjectType.CUSTOM)
                .setDefinition(ObjectDefinition.newBuilder()
                        .setObjectType(ObjectType.CUSTOM)
                        .setCustom(CustomDefinition.newBuilder()
                                .setCustomSchemaType("test_job_context")
                                .setCustomSchemaVersion(1)
                                .setCustomData(ByteString.copyFromUtf8("{}"))))
                .build());

        var flowId = createFlow(scenario);
        var models = importModels(scenario);
        var inputs = loadInputs(scenario);

        // The scenario runs as it does without a context, its job and outputs record the context and its part
        var jobId = runFlow(scenario, flowId, models, inputs, Map.of(), MetadataUtil.selectorFor(contextId), "part_a");
        var result = checkResult(scenario, jobId, 1);

        checkContext(MetadataUtil.selectorForLatest(jobId), contextId, "part_a");

        for (var output : result.getOutputsMap().values())
            checkContext(output, contextId, "part_a");

        checkContext(result.getLogFileId(), contextId, "part_a");
    }

    static List<String> templateScenarios() {
        return TEMPLATE_SCENARIOS;
    }

    @ParameterizedTest
    @MethodSource("templateScenarios")
    @Timeout(value = 5, unit = TimeUnit.MINUTES)
    void scenarioLaunchedFromTemplate(String scenarioName) throws Exception {

        var scenario = FlowScenario.load(platform.tracRepoDir(), scenarioName);

        var flowId = createFlow(scenario);
        var models = importModels(scenario);
        var inputs = loadInputs(scenario);

        var flow = scenario.flow();
        var inputNodes = flow.getNodesMap().entrySet().stream()
                .filter(node -> node.getValue().getNodeType() == FlowNodeType.INPUT_NODE)
                .map(Map.Entry::getKey)
                .collect(Collectors.toList());

        var modelArguments = inputNodes.stream().allMatch(flow::containsInputs);

        var runFlow = RunFlowJob.newBuilder().setFlow(MetadataUtil.selectorFor(flowId));

        var template = JobTemplateDefinition.newBuilder()
                .setJob(JobDefinition.newBuilder()
                        .setJobType(JobType.RUN_FLOW)
                        .setRunFlow(runFlow));

        var launch = JobLaunchRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setJobType(JobType.RUN_FLOW);

        scenario.parameters().forEach((name, value) -> {
            template.putParameters(name, JobTemplateParameter.newBuilder().setTarget(name).build());
            launch.putParameters(name, value);
        });

        models.forEach((node, id) -> {
            if (modelArguments) {
                template.putModels(node + "_model", JobTemplateModel.newBuilder().setTarget(node).build());
                launch.putModels(node + "_model", MetadataUtil.selectorFor(id));
            }
            else {
                runFlow.putModels(node, MetadataUtil.selectorFor(id));
            }
        });

        inputs.forEach((input, id) -> {
            template.putInputs(input, JobTemplateInput.newBuilder().setTarget(input).build());
            launch.putInputs(input, MetadataUtil.selectorFor(id));
        });

        inputNodes.stream().filter(input -> !inputs.containsKey(input)).forEach(input ->
                template.putInputs(input, JobTemplateInput.newBuilder().setTarget(input).setOptional(true).build()));

        template.getJobBuilder().setRunFlow(runFlow);

        var templateId = platform.orchClientBlocking().createJobTemplate(MetadataWriteRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setObjectType(ObjectType.JOB_TEMPLATE)
                .setDefinition(ObjectDefinition.newBuilder()
                        .setObjectType(ObjectType.JOB_TEMPLATE)
                        .setJobTemplate(template))
                .build());

        launch.setTemplate(MetadataUtil.selectorFor(templateId, false, true));

        var jobId = platform.orchClientBlocking().launchJob(launch.build()).getJobId();
        var result = checkResult(scenario, jobId, 1);

        var launchedJob = platform.metaClientBlocking().readObject(MetadataReadRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setSelector(MetadataUtil.selectorFor(jobId))
                .build()).getDefinition().getJob().getRunFlow();

        for (var input : inputNodes)
            Assertions.assertEquals(inputs.containsKey(input), launchedJob.containsInputs(input), input);

        for (var output : result.getOutputsMap().values()) {

            var outputTag = platform.metaClientBlocking().readObject(MetadataReadRequest.newBuilder()
                    .setTenant(TEST_TENANT)
                    .setSelector(output)
                    .build());

            Assertions.assertEquals(
                    templateId.getObjectId(),
                    MetadataCodec.decodeStringValue(outputTag.getAttrsOrThrow(MetadataConstants.TRAC_JOB_TEMPLATE_ATTR)));
        }
    }

    private TagHeader createFlow(FlowScenario scenario) {

        var metaClient = platform.metaClientBlocking();

        var flowId = metaClient.createObject(MetadataWriteRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setObjectType(ObjectType.FLOW)
                .setDefinition(ObjectDefinition.newBuilder()
                        .setObjectType(ObjectType.FLOW)
                        .setFlow(scenario.flow()))
                .build());

        scenario.flowV2().ifPresent(flowV2 -> metaClient.updateObject(MetadataWriteRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setObjectType(ObjectType.FLOW)
                .setPriorVersion(MetadataUtil.selectorFor(flowId))
                .setDefinition(ObjectDefinition.newBuilder()
                        .setObjectType(ObjectType.FLOW)
                        .setFlow(flowV2))
                .build()));

        return flowId;
    }

    private Map<String, TagHeader> importModels(FlowScenario scenario) throws Exception {

        var modelVersion = GitHelpers.getCurrentCommit();
        var models = new LinkedHashMap<String, TagHeader>();

        for (var node : scenario.models().keySet()) {

            var entryPoint = scenario.models().get(node);

            if (!importedModels.containsKey(entryPoint)) {
                var modelStub = scenario.modelDefinition(node, MODEL_REPO, modelVersion);
                var modelTag = Helpers.doModelImport(platform, TEST_TENANT, modelStub, List.of(), List.of());
                importedModels.put(entryPoint, modelTag.getHeader());
            }

            models.put(node, importedModels.get(entryPoint));
        }

        return models;
    }

    private Map<String, TagHeader> loadInputs(FlowScenario scenario) throws Exception {

        var dataClient = platform.dataClientBlocking();
        var inputs = new LinkedHashMap<String, TagHeader>();

        for (var input : scenario.inputs().keySet()) {

            var requirement = scenario.inputRequirement(input);
            var platformData = scenario.platformData(input);
            var dataFile = platformData.getKey();
            var schema = platformData.getValue();
            var content = ByteString.copyFrom(scenario.platformContent(input));

            if (requirement.getObjectType() == ObjectType.FILE) {

                inputs.put(input, dataClient.createSmallFile(FileWriteRequest.newBuilder()
                        .setTenant(TEST_TENANT)
                        .setName(dataFile.getFileName().toString())
                        .setMimeType(requirement.getFileType().getMimeType())
                        .setContent(content)
                        .build()));
            }
            else {

                var isStruct = schema.getSchemaType() == SchemaType.STRUCT_SCHEMA;

                inputs.put(input, dataClient.createSmallDataset(DataWriteRequest.newBuilder()
                        .setTenant(TEST_TENANT)
                        .setSchema(schema)
                        .setFormat(isStruct ? "application/json" : "text/csv")
                        .setContent(content)
                        .build()));
            }
        }

        return inputs;
    }

    private TagHeader runFlow(
            FlowScenario scenario, TagHeader flowId,
            Map<String, TagHeader> models, Map<String, TagHeader> inputs,
            Map<String, TagSelector> priorOutputs, TagSelector context) {

        return runFlow(scenario, flowId, models, inputs, priorOutputs, context, null);
    }

    private TagHeader runFlow(
            FlowScenario scenario, TagHeader flowId,
            Map<String, TagHeader> models, Map<String, TagHeader> inputs,
            Map<String, TagSelector> priorOutputs, TagSelector context, String contextPart) {

        var runFlow = RunFlowJob.newBuilder()
                .setFlow(MetadataUtil.selectorFor(flowId))
                .putAllParameters(scenario.parameters())
                .putAllPriorOutputs(priorOutputs);

        models.forEach((node, id) -> runFlow.putModels(node, MetadataUtil.selectorFor(id)));
        inputs.forEach((input, id) -> runFlow.putInputs(input, MetadataUtil.selectorFor(id)));

        var job = JobDefinition.newBuilder()
                .setJobType(JobType.RUN_FLOW)
                .setRunFlow(runFlow);

        if (context != null)
            job.setContext(context);

        if (contextPart != null)
            job.setContextPart(contextPart);

        var jobRequest = JobRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setJob(job)
                .build();

        return Helpers.startJob(platform.orchClientBlocking(), jobRequest).getJobId();
    }

    private ResultDefinition checkResult(FlowScenario scenario, TagHeader jobId, int expectedVersion) {

        var metaClient = platform.metaClientBlocking();
        var jobStatus = waitForCompletion(jobId);

        var jobTag = metaClient.readObject(MetadataReadRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setSelector(MetadataUtil.selectorForLatest(jobId))
                .build());

        var result = metaClient.readObject(MetadataReadRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setSelector(jobTag.getDefinition().getJob().getResultId())
                .build())
                .getDefinition().getResult();

        if (scenario.outcome() == FlowScenario.Outcome.SUCCEEDED) {
            Assertions.assertEquals(JobStatusCode.SUCCEEDED, jobStatus.getStatusCode(), jobStatus.getStatusMessage());
        }
        else {
            Assertions.assertEquals(JobStatusCode.FAILED, jobStatus.getStatusCode());
            Assertions.assertTrue(
                    result.getStatusMessage().startsWith(scenario.error()),
                    String.format("Expected an error starting [%s], got [%s]", scenario.error(), result.getStatusMessage()));
        }

        Assertions.assertEquals(scenario.outputs().keySet(), result.getOutputsMap().keySet(), "Saved outputs");

        for (var output : scenario.outputs().entrySet()) {

            var outputTag = metaClient.readObject(MetadataReadRequest.newBuilder()
                    .setTenant(TEST_TENANT)
                    .setSelector(result.getOutputsOrThrow(output.getKey()))
                    .build());

            var header = outputTag.getHeader();
            Assertions.assertEquals(output.getValue(), header.getObjectType(), "Output [" + output.getKey() + "]");
            Assertions.assertEquals(expectedVersion, header.getObjectVersion(), "Version of output [" + output.getKey() + "]");

            var outputNode = scenario.flow().getNodesOrThrow(output.getKey());

            for (var nodeAttr : outputNode.getNodeAttrsList())
                Assertions.assertEquals(nodeAttr.getValue(), outputTag.getAttrsOrThrow(nodeAttr.getAttrName()));

            var content = readOutput(scenario, output.getKey(), result.getOutputsOrThrow(output.getKey()));
            var mismatch = FlowScenario.contentMismatch(scenario.expectedContent(output.getKey()), content);

            Assertions.assertNull(mismatch, String.format("Content of output [%s] %s", output.getKey(), mismatch));
        }

        checkModelLogLines(scenario, result);

        return result;
    }

    private void checkContext(TagSelector selector, TagHeader contextId, String contextPart) {

        var tag = platform.metaClientBlocking().readObject(MetadataReadRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setSelector(selector)
                .build());

        var objectKey = MetadataUtil.objectKey(tag.getHeader());

        Assertions.assertEquals(
                contextId.getObjectId(),
                MetadataCodec.decodeStringValue(tag.getAttrsOrThrow(MetadataConstants.TRAC_JOB_CONTEXT_ATTR)),
                objectKey);

        Assertions.assertEquals(
                contextId.getObjectVersion(),
                MetadataCodec.decodeIntegerValue(tag.getAttrsOrThrow(MetadataConstants.TRAC_JOB_CONTEXT_VERSION_ATTR)),
                objectKey);

        Assertions.assertEquals(
                contextPart,
                MetadataCodec.decodeStringValue(tag.getAttrsOrThrow(MetadataConstants.TRAC_JOB_CONTEXT_PART_ATTR)),
                objectKey);
    }

    private void checkRejected(FlowScenario scenario, Runnable submit) {

        var e = Assertions.assertThrows(StatusRuntimeException.class, submit::run, "Expected the job to be rejected");

        var errorDetails = e.getTrailers() != null ? e.getTrailers().get(TRAC_ERROR_DETAILS_KEY) : null;
        var errors = errorDetails != null
                ? errorDetails.getItemsList().stream().map(TracErrorItem::getDetail).collect(Collectors.toList())
                : List.<String>of();

        Assertions.assertTrue(
                errors.stream().anyMatch(error -> error.startsWith(scenario.error())),
                String.format("Expected an error starting [%s], got %s", scenario.error(), errors));
    }

    private Object readOutput(FlowScenario scenario, String outputName, TagSelector outputSelector) {

        var socket = scenario.outputRequirement(outputName);
        var dataClient = platform.dataClientBlocking();

        if (socket.getObjectType() == ObjectType.FILE) {

            var file = dataClient.readSmallFile(FileReadRequest.newBuilder()
                    .setTenant(TEST_TENANT)
                    .setSelector(outputSelector)
                    .build());

            return scenario.outputContent(outputName, file.getContent().toByteArray());
        }

        var isStruct = socket.getSchema().getSchemaType() == SchemaType.STRUCT_SCHEMA;

        var data = dataClient.readSmallDataset(DataReadRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setSelector(outputSelector)
                .setFormat(isStruct ? "application/json" : "text/csv")
                .build());

        return scenario.outputContent(outputName, data.getContent().toByteArray());
    }

    private void checkModelLogLines(FlowScenario scenario, ResultDefinition result) {

        Assertions.assertTrue(result.hasLogFileId(), "Job has no log file");

        var logFile = platform.dataClientBlocking().readSmallFile(FileReadRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setSelector(result.getLogFileId())
                .build());

        var logText = logFile.getContent().toStringUtf8();

        var classesRun = scenario.models().entrySet().stream()
                .filter(node -> scenario.ran().contains(node.getKey()))
                .map(node -> modelClass(node.getValue()))
                .collect(Collectors.toSet());

        var classesNotRun = scenario.models().values().stream()
                .map(RunFlowScenarioTest::modelClass)
                .filter(modelClass -> !classesRun.contains(modelClass))
                .collect(Collectors.toSet());

        for (var modelClass : classesRun)
            Assertions.assertTrue(logText.contains(String.format(MODEL_LOG_LINE, modelClass)), "Log line for " + modelClass);

        for (var modelClass : classesNotRun)
            Assertions.assertFalse(logText.contains(String.format(MODEL_LOG_LINE, modelClass)), "Unexpected log line for " + modelClass);
    }

    private static String modelClass(String entryPoint) {
        return entryPoint.substring(entryPoint.lastIndexOf('.') + 1);
    }

    private JobStatus waitForCompletion(TagHeader jobId) {

        var statusRequest = JobStatusRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setSelector(MetadataUtil.selectorFor(jobId))
                .build();

        var orchClient = platform.orchClientBlocking();
        var jobStatus = orchClient.checkJob(statusRequest);

        while (!COMPLETED_STATES.contains(jobStatus.getStatusCode())) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(200));
            jobStatus = orchClient.checkJob(statusRequest);
        }

        return jobStatus;
    }
}
