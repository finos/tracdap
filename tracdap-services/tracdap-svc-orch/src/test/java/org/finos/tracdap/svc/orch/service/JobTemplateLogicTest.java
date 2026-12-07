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

import org.finos.tracdap.api.JobLaunchRequest;
import org.finos.tracdap.api.TracErrorDetails;
import org.finos.tracdap.api.TracErrorItem;
import org.finos.tracdap.common.exception.EConsistencyValidation;
import org.finos.tracdap.common.exception.EInputValidation;
import org.finos.tracdap.common.metadata.MetadataCodec;
import org.finos.tracdap.metadata.*;
import org.finos.tracdap.test.flows.FlowScenario;
import org.finos.tracdap.test.meta.SampleMetadata;
import org.finos.tracdap.common.metadata.MetadataUtil;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.List;


class JobTemplateLogicTest {

    private static final TagSelector FLOW = MetadataUtil.selectorFor(SampleMetadata.newHeader(ObjectType.FLOW));
    private static final TagSelector MODEL_A = MetadataUtil.selectorFor(SampleMetadata.newHeader(ObjectType.MODEL));
    private static final TagSelector MODEL_B = MetadataUtil.selectorFor(SampleMetadata.newHeader(ObjectType.MODEL));
    private static final TagSelector DATA_1 = MetadataUtil.selectorFor(SampleMetadata.newHeader(ObjectType.DATA));
    private static final TagSelector DATA_2 = MetadataUtil.selectorFor(SampleMetadata.newHeader(ObjectType.DATA));

    private static JobTemplateDefinition runFlowTemplate() {

        return JobTemplateDefinition.newBuilder()
                .setJob(JobDefinition.newBuilder()
                        .setJobType(JobType.RUN_FLOW)
                        .setRunFlow(RunFlowJob.newBuilder()
                                .setFlow(FLOW)
                                .putModels("model_a", MODEL_A)
                                .putParameters("fixed_param", MetadataCodec.encodeValue(1L))))
                .putParameters("reporting_date", JobTemplateParameter.newBuilder().setTarget("date_param").build())
                .putParameters("scale", JobTemplateParameter.newBuilder().setTarget("scale_param").setOptional(true)
                        .setDefaultValue(MetadataCodec.encodeValue(2.0)).build())
                .putInputs("portfolio", JobTemplateInput.newBuilder().setTarget("accounts").build())
                .putInputs("exclusions", JobTemplateInput.newBuilder().setTarget("exclude_ids").setOptional(true).build())
                .putModels("scorecard", JobTemplateModel.newBuilder().setTarget("model_b").build())
                .build();
    }

    private static final Path TRAC_REPO_DIR = FlowScenario.findTracRepoDir();

    static List<String> scenarios() {
        return FlowScenario.scenarioNames(TRAC_REPO_DIR);
    }

    @ParameterizedTest
    @MethodSource("scenarios")
    void runFlow_scenarioLaunchedAsItsJob(String scenarioName) {

        var scenario = FlowScenario.load(TRAC_REPO_DIR, scenarioName);

        var runFlow = RunFlowJob.newBuilder()
                .setFlow(MetadataUtil.selectorFor(SampleMetadata.newHeader(ObjectType.FLOW)))
                .putAllParameters(scenario.parameters());

        for (var node : scenario.models().keySet())
            runFlow.putModels(node, MetadataUtil.selectorFor(SampleMetadata.newHeader(ObjectType.MODEL)));

        for (var input : scenario.inputs().keySet())
            runFlow.putInputs(input, MetadataUtil.selectorFor(SampleMetadata.newHeader(ObjectType.DATA)));

        var job = JobDefinition.newBuilder().setJobType(JobType.RUN_FLOW).setRunFlow(runFlow).build();

        var template = JobTemplateDefinition.newBuilder();
        var launch = JobLaunchRequest.newBuilder().setJobType(JobType.RUN_FLOW);

        for (var param : runFlow.getParametersMap().entrySet()) {
            var name = "arg_" + param.getKey();
            template.putParameters(name, JobTemplateParameter.newBuilder().setTarget(param.getKey()).build());
            launch.putParameters(name, param.getValue());
        }

        for (var input : runFlow.getInputsMap().entrySet()) {
            var name = "arg_" + input.getKey();
            template.putInputs(name, JobTemplateInput.newBuilder().setTarget(input.getKey()).build());
            launch.putInputs(name, input.getValue());
        }

        for (var model : runFlow.getModelsMap().entrySet()) {
            var name = "arg_" + model.getKey();
            template.putModels(name, JobTemplateModel.newBuilder().setTarget(model.getKey()).build());
            launch.putModels(name, model.getValue());
        }

        template.setJob(job.toBuilder().setRunFlow(runFlow.clone().clearParameters().clearInputs().clearModels()));

        var built = JobTemplateLogic.buildJob(template.build(), launch.build());

        Assertions.assertEquals(job, built, String.format("Scenario [%s]: the launched job must be the scenario's job", scenarioName));
    }

    @Test
    void runFlow_argumentsFilled() {

        var request = JobLaunchRequest.newBuilder()
                .putParameters("reporting_date", MetadataCodec.encodeValue("2026-11-30"))
                .putInputs("portfolio", DATA_1)
                .putModels("scorecard", MODEL_B)
                .build();

        var job = JobTemplateLogic.buildJob(runFlowTemplate(), request).getRunFlow();

        Assertions.assertEquals(FLOW, job.getFlow());
        Assertions.assertEquals(MODEL_A, job.getModelsOrThrow("model_a"));
        Assertions.assertEquals(MODEL_B, job.getModelsOrThrow("model_b"));
        Assertions.assertEquals(MetadataCodec.encodeValue(1L), job.getParametersOrThrow("fixed_param"));
        Assertions.assertEquals(MetadataCodec.encodeValue("2026-11-30"), job.getParametersOrThrow("date_param"));
        Assertions.assertEquals(DATA_1, job.getInputsOrThrow("accounts"));

        // An optional parameter left out takes its default, an optional input left out is left out of the job
        Assertions.assertEquals(MetadataCodec.encodeValue(2.0), job.getParametersOrThrow("scale_param"));
        Assertions.assertFalse(job.containsInputs("exclude_ids"));
    }

    @Test
    void runFlow_suppliedValueOverDefault() {

        var request = JobLaunchRequest.newBuilder()
                .putParameters("reporting_date", MetadataCodec.encodeValue("2026-11-30"))
                .putParameters("scale", MetadataCodec.encodeValue(5.0))
                .putInputs("portfolio", DATA_1)
                .putInputs("exclusions", DATA_2)
                .putModels("scorecard", MODEL_B)
                .build();

        var job = JobTemplateLogic.buildJob(runFlowTemplate(), request).getRunFlow();

        Assertions.assertEquals(MetadataCodec.encodeValue(5.0), job.getParametersOrThrow("scale_param"));
        Assertions.assertEquals(DATA_2, job.getInputsOrThrow("exclude_ids"));
    }

    @Test
    void contextFromLaunchRequest() {

        var context = MetadataUtil.selectorFor(SampleMetadata.newHeader(ObjectType.CUSTOM));

        var request = JobLaunchRequest.newBuilder()
                .putParameters("reporting_date", MetadataCodec.encodeValue("2026-11-30"))
                .putInputs("portfolio", DATA_1)
                .putModels("scorecard", MODEL_B)
                .setContext(context)
                .setContextPart("slot_a")
                .build();

        var job = JobTemplateLogic.buildJob(runFlowTemplate(), request);

        Assertions.assertEquals(context, job.getContext());
        Assertions.assertEquals("slot_a", job.getContextPart());

        var noContext = JobTemplateLogic.buildJob(runFlowTemplate(), request.toBuilder().clearContext().clearContextPart().build());

        Assertions.assertFalse(noContext.hasContext());
        Assertions.assertFalse(noContext.hasContextPart());
    }

    @Test
    void runModel_argumentsFilled() {

        var template = JobTemplateDefinition.newBuilder()
                .setJob(JobDefinition.newBuilder()
                        .setJobType(JobType.RUN_MODEL)
                        .setRunModel(RunModelJob.newBuilder().setModel(MODEL_A)))
                .putParameters("framework", JobTemplateParameter.newBuilder().setTarget("data_framework").build())
                .putInputs("portfolio", JobTemplateInput.newBuilder().setTarget("round_trip_input").build())
                .build();

        var request = JobLaunchRequest.newBuilder()
                .putParameters("framework", MetadataCodec.encodeValue("pandas"))
                .putInputs("portfolio", DATA_1)
                .build();

        var job = JobTemplateLogic.buildJob(template, request).getRunModel();

        Assertions.assertEquals(MODEL_A, job.getModel());
        Assertions.assertEquals(MetadataCodec.encodeValue("pandas"), job.getParametersOrThrow("data_framework"));
        Assertions.assertEquals(DATA_1, job.getInputsOrThrow("round_trip_input"));
    }

    private static JobTemplateDefinition importTemplate() {

        var capture = CaptureSource.newBuilder()
                .setLocation(ExternalLocation.newBuilder().setStorageKey("landing"))
                .setSchemaSource(CaptureSchemaSource.CAPTURE_SCHEMA_FILE)
                .build();

        return JobTemplateDefinition.newBuilder()
                .setJob(JobDefinition.newBuilder()
                        .setJobType(JobType.IMPORT_DATA)
                        .setImportData(ImportDataJob.newBuilder()
                                .putCaptures("accounts", capture)
                                .putCaptures("extra", capture)
                                .putCaptures("fixed", capture.toBuilder().setLocation(capture.getLocation().toBuilder().setStoragePath("fixed.csv")).build())))
                .putPaths("accounts_file", JobTemplatePath.newBuilder().setTarget("accounts").build())
                .putPaths("extra_file", JobTemplatePath.newBuilder().setTarget("extra").setOptional(true).build())
                .build();
    }

    @Test
    void import_pathsFilled() {

        var request = JobLaunchRequest.newBuilder()
                .putPaths("accounts_file", "2026-11/accounts.parquet")
                .build();

        var captures = JobTemplateLogic.buildJob(importTemplate(), request).getImportData().getCapturesMap();

        Assertions.assertEquals("2026-11/accounts.parquet", captures.get("accounts").getLocation().getStoragePath());
        Assertions.assertEquals("landing", captures.get("accounts").getLocation().getStorageKey());
        Assertions.assertEquals("fixed.csv", captures.get("fixed").getLocation().getStoragePath());

        // An optional path with no value and no default leaves its capture out
        Assertions.assertFalse(captures.containsKey("extra"));
    }

    @Test
    void import_staticCheckJobFillsPaths() {

        var template = importTemplate().toBuilder()
                .putPaths("extra_file", JobTemplatePath.newBuilder().setTarget("extra").setOptional(true)
                        .setDefaultValue("defaults/extra.csv").build())
                .build();

        var captures = JobTemplateLogic.staticCheckJob(template).getImportData().getCapturesMap();

        Assertions.assertEquals(JobTemplateLogic.pathArgumentPlaceholder("accounts"), captures.get("accounts").getLocation().getStoragePath());
        Assertions.assertEquals("defaults/extra.csv", captures.get("extra").getLocation().getStoragePath());
        Assertions.assertEquals("fixed.csv", captures.get("fixed").getLocation().getStoragePath());
    }

    @Test
    void import_staticCheckJobPlaceholdersDistinct() {

        var captures = JobTemplateLogic.staticCheckJob(importTemplate()).getImportData().getCapturesMap();

        Assertions.assertNotEquals(
                captures.get("accounts").getLocation().getStoragePath(),
                captures.get("extra").getLocation().getStoragePath());
    }

    @Test
    void export_pathsFilled() {

        var placement = PlacementTarget.newBuilder()
                .setDataId(DATA_1)
                .setLocation(ExternalLocation.newBuilder().setStorageKey("outbound"))
                .build();

        var template = JobTemplateDefinition.newBuilder()
                .setJob(JobDefinition.newBuilder()
                        .setJobType(JobType.EXPORT_DATA)
                        .setExportData(ExportDataJob.newBuilder().putPlacements("report", placement)))
                .putPaths("report_file", JobTemplatePath.newBuilder().setTarget("report").setOptional(true)
                        .setDefaultValue("reports/latest.csv").build())
                .build();

        var defaulted = JobTemplateLogic.buildJob(template, JobLaunchRequest.getDefaultInstance());
        Assertions.assertEquals("reports/latest.csv", defaulted.getExportData().getPlacementsOrThrow("report").getLocation().getStoragePath());

        var supplied = JobTemplateLogic.buildJob(template, JobLaunchRequest.newBuilder().putPaths("report_file", "reports/2026-11.csv").build());
        Assertions.assertEquals("reports/2026-11.csv", supplied.getExportData().getPlacementsOrThrow("report").getLocation().getStoragePath());
    }

    @Test
    void argumentErrors_reportedAgainstArguments() {

        var details = TracErrorDetails.newBuilder()
                .setMessage("Consistency check failed for [JobDefinition]")
                .addItems(TracErrorItem.newBuilder().setFieldPath("runFlow.inputs[accounts]").setDetail("Wrong schema"))
                .addItems(TracErrorItem.newBuilder().setFieldPath("job.runFlow.parameters[date_param]").setDetail("Wrong type"))
                .addItems(TracErrorItem.newBuilder().setFieldPath("runFlow.models[model_b].objectVersion").setDetail("Bad model"))
                .addItems(TracErrorItem.newBuilder().setFieldPath("runFlow.models[model_a]").setDetail("Fixed model"))
                .addItems(TracErrorItem.newBuilder().setFieldPath("runFlow.inputs[accounts_extra]").setDetail("Not an argument"))
                .build();

        var error = JobTemplateLogic.argumentErrors(runFlowTemplate(), new EConsistencyValidation(details.getMessage(), details));

        Assertions.assertInstanceOf(EConsistencyValidation.class, error);

        var items = error.getDetails().getItemsList();
        Assertions.assertEquals("inputs[portfolio]", items.get(0).getFieldPath());
        Assertions.assertEquals("Argument [portfolio]: Wrong schema", items.get(0).getDetail());
        Assertions.assertEquals("parameters[reporting_date]", items.get(1).getFieldPath());
        Assertions.assertEquals("Argument [reporting_date]: Wrong type", items.get(1).getDetail());
        Assertions.assertEquals("models[scorecard]", items.get(2).getFieldPath());
        Assertions.assertEquals("Argument [scorecard]: Bad model", items.get(2).getDetail());

        // Fixed values are not arguments, their errors keep the job's field path
        Assertions.assertEquals("runFlow.models[model_a]", items.get(3).getFieldPath());
        Assertions.assertEquals("Fixed model", items.get(3).getDetail());
        Assertions.assertEquals("runFlow.inputs[accounts_extra]", items.get(4).getFieldPath());
    }

    @Test
    void argumentErrors_pathArguments() {

        var details = TracErrorDetails.newBuilder()
                .setMessage("Validation failed for [JobRequest]")
                .addItems(TracErrorItem.newBuilder().setFieldPath("job.importData.captures[extra].location.storagePath").setDetail("Not a data file"))
                .build();

        var error = JobTemplateLogic.argumentErrors(importTemplate(), new EInputValidation(details.getMessage(), details));

        Assertions.assertInstanceOf(EInputValidation.class, error);
        Assertions.assertEquals("paths[extra_file]", error.getDetails().getItems(0).getFieldPath());
        Assertions.assertEquals("Argument [extra_file]: Not a data file", error.getDetails().getItems(0).getDetail());
    }
}
