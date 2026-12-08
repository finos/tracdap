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
package org.finos.tracdap.common.validation.consistency;

import org.finos.tracdap.api.JobLaunchRequest;
import org.finos.tracdap.api.TracErrorItem;
import org.finos.tracdap.common.exception.EConsistencyValidation;
import org.finos.tracdap.common.exception.EVersionValidation;
import org.finos.tracdap.common.metadata.MetadataBundle;
import org.finos.tracdap.common.metadata.MetadataCodec;
import org.finos.tracdap.common.metadata.MetadataUtil;
import org.finos.tracdap.common.metadata.ResourceBundle;
import org.finos.tracdap.common.validation.Validator;
import org.finos.tracdap.metadata.*;
import org.finos.tracdap.test.flows.FlowScenario;

import com.google.protobuf.Message;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.*;
import java.util.stream.Collectors;


/**
 * Consistency checks of job templates and launch requests, built on flows from the flow scenario catalogue.
 */
class JobTemplateConsistencyTest {

    private static final Path TRAC_REPO_DIR = FlowScenario.findTracRepoDir();

    private final Validator validator = new Validator();

    // declared_full: input [accounts] -> filter -> aggregate -> output [region_totals], parameter [min_amount], declared
    // chain: the same graph, undeclared

    private static FlowScenarioTest.ScenarioJob scenarioJob(String name) {
        return new FlowScenarioTest.ScenarioJob(FlowScenario.load(TRAC_REPO_DIR, name));
    }

    private static TagHeader addObject(MetadataBundle metadata, ObjectType objectType, ObjectDefinition definition) {

        var header = TagHeader.newBuilder()
                .setObjectType(objectType)
                .setObjectId(UUID.randomUUID().toString())
                .setObjectVersion(1)
                .setTagVersion(1)
                .build();

        var latest = TagSelector.newBuilder()
                .setObjectType(objectType)
                .setObjectId(header.getObjectId())
                .setLatestObject(true)
                .setLatestTag(true)
                .build();

        metadata.addToBundle(
                Map.of(MetadataUtil.objectKey(latest), header),
                Map.of(MetadataUtil.objectKey(header), definition),
                Map.of());

        return header;
    }

    private static TagHeader addData(MetadataBundle metadata, SchemaDefinition schema) {
        return addObject(metadata, ObjectType.DATA, ObjectDefinition.newBuilder()
                .setObjectType(ObjectType.DATA)
                .setData(DataDefinition.newBuilder().setSchema(schema))
                .build());
    }

    private static TagHeader addFile(MetadataBundle metadata) {
        return addObject(metadata, ObjectType.FILE, ObjectDefinition.newBuilder()
                .setObjectType(ObjectType.FILE)
                .setFile(FileDefinition.newBuilder().setName("notes.txt").setExtension("txt").setMimeType("text/plain"))
                .build());
    }

    private static JobTemplateDefinition.Builder inputArgument(JobDefinition jobDef) {

        var runFlow = jobDef.getRunFlow().toBuilder().clearInputs();

        return JobTemplateDefinition.newBuilder()
                .setJob(jobDef.toBuilder().setRunFlow(runFlow))
                .putInputs("portfolio", JobTemplateInput.newBuilder().setTarget("accounts").build());
    }

    private void expectValid(Message msg, MetadataBundle metadata) {
        Assertions.assertDoesNotThrow(() -> validator.validateConsistency(msg, metadata, ResourceBundle.empty()));
    }

    private void expectError(Message msg, MetadataBundle metadata, String expected) {
        expectError(msg, metadata, ResourceBundle.empty(), expected);
    }

    private void expectError(Message msg, MetadataBundle metadata, ResourceBundle resources, String expected) {

        var error = Assertions.assertThrows(EConsistencyValidation.class,
                () -> validator.validateConsistency(msg, metadata, resources));

        var details = error.getDetails().getItemsList().stream()
                .map(TracErrorItem::getDetail)
                .collect(Collectors.toList());

        Assertions.assertTrue(
                details.stream().anyMatch(detail -> detail.contains(expected)),
                String.format("Expected an error containing [%s], got %s", expected, details));
    }


    // -----------------------------------------------------------------------------------------------------------------
    //   Templates, run flow
    // -----------------------------------------------------------------------------------------------------------------


    @Test
    void runFlow_argumentTargetsMissing() {

        var job = scenarioJob("declared_full");
        var jobDef = job.definition(false);

        var param = JobTemplateDefinition.newBuilder().setJob(jobDef)
                .putParameters("x", JobTemplateParameter.newBuilder().setTarget("not_a_param").build());
        expectError(param.build(), job.metadata, "Argument [x] targets parameter [not_a_param], which the flow does not have");

        var input = JobTemplateDefinition.newBuilder().setJob(jobDef)
                .putInputs("x", JobTemplateInput.newBuilder().setTarget("not_an_input").build());
        expectError(input.build(), job.metadata, "Argument [x] targets input [not_an_input], which the flow does not have");

        var model = JobTemplateDefinition.newBuilder().setJob(jobDef)
                .putModels("x", JobTemplateModel.newBuilder().setTarget("not_a_node").build());
        expectError(model.build(), job.metadata, "Argument [x] targets model node [not_a_node], which the flow does not have");
    }

    @Test
    void runFlow_targetNeitherFixedNorArgument() {

        var job = scenarioJob("declared_full");
        var jobDef = job.definition(false);
        var runFlow = jobDef.getRunFlow().toBuilder().clearInputs();

        var template = JobTemplateDefinition.newBuilder().setJob(jobDef.toBuilder().setRunFlow(runFlow));
        expectError(template.build(), job.metadata, "Missing required input [accounts]");
    }

    @Test
    void runFlow_modelArgumentNeedsDeclaredFlow() {

        for (var scenarioName : List.of("chain", "declared_full")) {

            var job = scenarioJob(scenarioName);
            var jobDef = job.definition(false);
            var runFlow = jobDef.getRunFlow().toBuilder().removeModels("aggregate");

            var template = JobTemplateDefinition.newBuilder()
                    .setJob(jobDef.toBuilder().setRunFlow(runFlow))
                    .putModels("summary_model", JobTemplateModel.newBuilder().setTarget("aggregate").build())
                    .build();

            if (scenarioName.equals("chain"))
                expectError(template, job.metadata, "Model node [aggregate] can be an argument only in a flow that declares its inputs");
            else
                expectValid(template, job.metadata);
        }
    }

    @Test
    void runFlow_modelArgumentInFlowWithoutParameters() {

        var job = scenarioJob("type_only");
        var jobDef = job.definition(false);
        var runFlow = jobDef.getRunFlow().toBuilder().removeModels("aggregate");

        var template = JobTemplateDefinition.newBuilder()
                .setJob(jobDef.toBuilder().setRunFlow(runFlow))
                .putModels("summary_model", JobTemplateModel.newBuilder().setTarget("aggregate").build())
                .build();

        expectValid(template, job.metadata);
    }

    @Test
    void runFlow_launchedModelCheckedByJobValidation() {

        // The template accepts any model at [filter], the job built at launch gets the full job validation

        var job = scenarioJob("declared_full");
        var jobDef = job.definition(false);
        var scenario = FlowScenario.load(TRAC_REPO_DIR, "two_params");

        var undeclaredParam = addObject(job.metadata, ObjectType.MODEL, ObjectDefinition.newBuilder()
                .setObjectType(ObjectType.MODEL)
                .setModel(scenario.modelDefinition("split", "scenario_repo", "scenario"))
                .build());

        var launched = jobDef.toBuilder()
                .setRunFlow(jobDef.getRunFlow().toBuilder().putModels("filter", MetadataUtil.selectorFor(undeclaredParam)))
                .build();

        expectError(launched, job.metadata, "is not declared in the flow");

        var aggregateModel = jobDef.getRunFlow().getModelsOrThrow("aggregate");
        var wrongNode = jobDef.toBuilder()
                .setRunFlow(jobDef.getRunFlow().toBuilder().putModels("filter", aggregateModel))
                .build();

        expectError(wrongNode, job.metadata, "Model is not compatible with the flow");
    }

    @Test
    void runFlow_upstreamModelArgument_downstreamChecksWait() {

        // With [filter] an argument, the input of [aggregate] it feeds can only be checked at launch

        var job = scenarioJob("declared_full");
        var jobDef = job.definition(false);
        var runFlow = jobDef.getRunFlow().toBuilder().removeModels("filter");

        var template = JobTemplateDefinition.newBuilder()
                .setJob(jobDef.toBuilder().setRunFlow(runFlow))
                .putModels("filter_model", JobTemplateModel.newBuilder().setTarget("filter").build())
                .build();

        expectValid(template, job.metadata);
    }

    @Test
    void runFlow_parameterDefaultChecked() {

        var job = scenarioJob("declared_full");
        var jobDef = job.definition(false);
        var runFlow = jobDef.getRunFlow().toBuilder().clearParameters();

        var good = JobTemplateDefinition.newBuilder()
                .setJob(jobDef.toBuilder().setRunFlow(runFlow))
                .putParameters("min", JobTemplateParameter.newBuilder().setTarget("min_amount").setOptional(true)
                        .setDefaultValue(MetadataCodec.encodeValue(1.0)).build());
        expectValid(good.build(), job.metadata);

        var wrongType = JobTemplateDefinition.newBuilder()
                .setJob(jobDef.toBuilder().setRunFlow(runFlow))
                .putParameters("min", JobTemplateParameter.newBuilder().setTarget("min_amount").setOptional(true)
                        .setDefaultValue(MetadataCodec.encodeValue("not a float")).build());
        expectError(wrongType.build(), job.metadata, "Parameter [min_amount] has the wrong type");
    }

    @Test
    void runFlow_optionalInputArgument() {

        var job = scenarioJob("dynamic_optional_supplied");
        var jobDef = job.definition(false);
        var runFlow = jobDef.getRunFlow().toBuilder().clearInputs();

        var template = JobTemplateDefinition.newBuilder()
                .setJob(jobDef.toBuilder().setRunFlow(runFlow))
                .putInputs("source", JobTemplateInput.newBuilder().setTarget("source").build())
                .putInputs("exclusions", JobTemplateInput.newBuilder().setTarget("exclude_ids").setOptional(true).build());
        expectValid(template.build(), job.metadata);

        template.putInputs("source", JobTemplateInput.newBuilder().setTarget("source").setOptional(true).build());
        expectError(template.build(), job.metadata, "Argument [source] cannot be optional, its target input [source] is required");
    }

    @Test
    void runFlow_restrictedObject() {

        var job = scenarioJob("declared_full");
        var jobDef = job.definition(false);
        var schema = job.metadata.getObject(jobDef.getRunFlow().getInputsOrThrow("accounts")).getData().getSchema();

        var dataset = addData(job.metadata, schema);
        var template = inputArgument(jobDef);
        template.putInputs("portfolio", JobTemplateInput.newBuilder().setTarget("accounts").setObjectId(dataset.getObjectId()).build());
        expectValid(template.build(), job.metadata);

        var missing = UUID.randomUUID().toString();
        template.putInputs("portfolio", JobTemplateInput.newBuilder().setTarget("accounts").setObjectId(missing).build());
        expectError(template.build(), job.metadata, String.format("The restricted object [%s] of argument [portfolio] is not available", missing));

        var file = addFile(job.metadata);
        template.putInputs("portfolio", JobTemplateInput.newBuilder().setTarget("accounts").setObjectId(file.getObjectId()).build());
        expectError(template.build(), job.metadata, "is the wrong object type (expected DATA, got FILE)");
    }


    // -----------------------------------------------------------------------------------------------------------------
    //   Templates, run model, import and export
    // -----------------------------------------------------------------------------------------------------------------


    private static class ModelFixture {

        final MetadataBundle metadata = MetadataBundle.empty();
        final TagHeader modelId;
        final TagHeader inputId;

        ModelFixture() {

            var scenario = FlowScenario.load(TRAC_REPO_DIR, "chain");
            var model = scenario.modelDefinition("filter", "scenario_repo", "scenario");

            modelId = addObject(metadata, ObjectType.MODEL, ObjectDefinition.newBuilder()
                    .setObjectType(ObjectType.MODEL).setModel(model).build());

            inputId = addData(metadata, model.getInputsOrThrow("accounts").getSchema());
        }

        JobDefinition.Builder job() {
            return JobDefinition.newBuilder()
                    .setJobType(JobType.RUN_MODEL)
                    .setRunModel(RunModelJob.newBuilder().setModel(MetadataUtil.selectorFor(modelId)));
        }
    }

    @Test
    void runModel_arguments() {

        var fixture = new ModelFixture();

        var valid = JobTemplateDefinition.newBuilder().setJob(fixture.job())
                .putParameters("min", JobTemplateParameter.newBuilder().setTarget("min_amount").build())
                .putInputs("portfolio", JobTemplateInput.newBuilder().setTarget("accounts").build());
        expectValid(valid.build(), fixture.metadata);

        var badTarget = valid.clone()
                .putParameters("x", JobTemplateParameter.newBuilder().setTarget("not_a_param").build());
        expectError(badTarget.build(), fixture.metadata, "Argument [x] targets parameter [not_a_param], which the model does not have");

        var missingInput = JobTemplateDefinition.newBuilder().setJob(fixture.job())
                .putParameters("min", JobTemplateParameter.newBuilder().setTarget("min_amount").build());
        expectError(missingInput.build(), fixture.metadata, "Missing required input [accounts]");

        var missingParam = JobTemplateDefinition.newBuilder().setJob(fixture.job())
                .putInputs("portfolio", JobTemplateInput.newBuilder().setTarget("accounts").build());
        expectError(missingParam.build(), fixture.metadata, "Missing required parameter [min_amount]");

        var fixedJob = fixture.job();
        fixedJob.getRunModelBuilder().putInputs("accounts", MetadataUtil.selectorFor(fixture.inputId));
        var fixedInput = JobTemplateDefinition.newBuilder().setJob(fixedJob)
                .putParameters("min", JobTemplateParameter.newBuilder().setTarget("min_amount").build());
        expectValid(fixedInput.build(), fixture.metadata);

        var optionalRequired = JobTemplateDefinition.newBuilder().setJob(fixture.job())
                .putParameters("min", JobTemplateParameter.newBuilder().setTarget("min_amount").build())
                .putInputs("portfolio", JobTemplateInput.newBuilder().setTarget("accounts").setOptional(true).build());
        expectError(optionalRequired.build(), fixture.metadata, "Argument [portfolio] cannot be optional, its target input [accounts] is required");
    }

    @Test
    void importAndExport_storage() {

        var external = ResourceDefinition.newBuilder()
                .setResourceType(ResourceType.EXTERNAL_STORAGE)
                .setProtocol("LOCAL")
                .build();

        var resources = new ResourceBundle(Map.of("landing", external));

        var capture = CaptureSource.newBuilder()
                .setLocation(ExternalLocation.newBuilder().setStorageKey("landing"))
                .setSchemaSource(CaptureSchemaSource.CAPTURE_SCHEMA_FILE);

        var importTemplate = JobTemplateDefinition.newBuilder()
                .setJob(JobDefinition.newBuilder()
                        .setJobType(JobType.IMPORT_DATA)
                        .setImportData(ImportDataJob.newBuilder().putCaptures("accounts", capture.build())))
                .putPaths("accounts_file", JobTemplatePath.newBuilder().setTarget("accounts").build())
                .build();

        Assertions.assertDoesNotThrow(() -> validator.validateConsistency(importTemplate, MetadataBundle.empty(), resources));
        expectError(importTemplate, MetadataBundle.empty(), ResourceBundle.empty(), "Resource is not available for [landing]");
    }


    // -----------------------------------------------------------------------------------------------------------------
    //   Launch requests
    // -----------------------------------------------------------------------------------------------------------------


    private static class LaunchFixture {

        final MetadataBundle metadata = MetadataBundle.empty();
        final TagHeader templateId;
        final String restrictedModel = UUID.randomUUID().toString();

        LaunchFixture() {

            var template = JobTemplateDefinition.newBuilder()
                    .setJob(JobDefinition.newBuilder().setJobType(JobType.RUN_FLOW))
                    .putParameters("reporting_date", JobTemplateParameter.newBuilder().setTarget("reporting_date").build())
                    .putParameters("scale", JobTemplateParameter.newBuilder().setTarget("scale").setOptional(true)
                            .setDefaultValue(MetadataCodec.encodeValue(1.0)).build())
                    .putInputs("portfolio", JobTemplateInput.newBuilder().setTarget("accounts").build())
                    .putModels("scorecard", JobTemplateModel.newBuilder().setTarget("model_b").setObjectId(restrictedModel).build());

            templateId = addObject(metadata, ObjectType.JOB_TEMPLATE, ObjectDefinition.newBuilder()
                    .setObjectType(ObjectType.JOB_TEMPLATE).setJobTemplate(template).build());
        }

        JobLaunchRequest.Builder request() {

            return JobLaunchRequest.newBuilder()
                    .setTenant("ACME_CORP")
                    .setTemplate(MetadataUtil.selectorFor(templateId))
                    .setJobType(JobType.RUN_FLOW)
                    .putParameters("reporting_date", MetadataCodec.encodeValue("2026-11-30"))
                    .putInputs("portfolio", selector(ObjectType.DATA, UUID.randomUUID().toString()))
                    .putModels("scorecard", selector(ObjectType.MODEL, restrictedModel));
        }

        static TagSelector selector(ObjectType objectType, String objectId) {
            return TagSelector.newBuilder().setObjectType(objectType).setObjectId(objectId).setObjectVersion(3).setLatestTag(true).build();
        }
    }

    @Test
    void launch_valid() {

        var fixture = new LaunchFixture();
        expectValid(fixture.request().build(), fixture.metadata);
    }

    @Test
    void launch_jobTypeMustMatch() {

        var fixture = new LaunchFixture();
        var request = fixture.request().setJobType(JobType.EXPORT_DATA).build();

        expectError(request, fixture.metadata, "Job type [EXPORT_DATA] does not match the job template, which is [RUN_FLOW]");
    }

    @Test
    void launch_missingUnknownAndWrongMap() {

        var fixture = new LaunchFixture();

        var missing = fixture.request().removeInputs("portfolio").build();
        expectError(missing, fixture.metadata, "Missing required argument [portfolio]");

        var unknown = fixture.request().putParameters("not_an_argument", MetadataCodec.encodeValue(1L)).build();
        expectError(unknown, fixture.metadata, "Unknown argument [not_an_argument]");

        var wrongMap = fixture.request()
                .putInputs("reporting_date", LaunchFixture.selector(ObjectType.DATA, UUID.randomUUID().toString()))
                .build();
        expectError(wrongMap, fixture.metadata, "Argument [reporting_date] is a parameter argument, it cannot be given as a input");
    }

    @Test
    void launch_optionalLeftOut() {

        var fixture = new LaunchFixture();
        var request = fixture.request().removeParameters("scale").build();

        expectValid(request, fixture.metadata);
    }

    @Test
    void launch_restriction() {

        var fixture = new LaunchFixture();

        var otherObject = fixture.request()
                .putModels("scorecard", LaunchFixture.selector(ObjectType.MODEL, UUID.randomUUID().toString()))
                .build();
        expectError(otherObject, fixture.metadata,
                String.format("Argument [scorecard] must be a version of object [%s]", fixture.restrictedModel));

        for (var version : List.of(1, 7)) {
            var anyVersion = fixture.request()
                    .putModels("scorecard", LaunchFixture.selector(ObjectType.MODEL, fixture.restrictedModel).toBuilder().setObjectVersion(version).build())
                    .build();
            expectValid(anyVersion, fixture.metadata);
        }
    }

    @Test
    void launch_templateNotAvailable() {

        var fixture = new LaunchFixture();
        var request = fixture.request()
                .setTemplate(LaunchFixture.selector(ObjectType.JOB_TEMPLATE, UUID.randomUUID().toString()))
                .build();

        expectError(request, fixture.metadata, "Job template is not available");
    }


    // -----------------------------------------------------------------------------------------------------------------
    //   Versions
    // -----------------------------------------------------------------------------------------------------------------


    @Test
    void version_jobTypeAndTargetFixed() {

        var job = scenarioJob("declared_full");
        var jobDef = job.definition(false);

        var prior = JobTemplateDefinition.newBuilder().setJob(jobDef).build();

        var newParams = prior.toBuilder()
                .setJob(jobDef.toBuilder().setRunFlow(jobDef.getRunFlow().toBuilder().putParameters("min_amount", MetadataCodec.encodeValue(10.0))))
                .build();
        Assertions.assertDoesNotThrow(() -> validator.validateVersion(newParams, prior));

        var otherFlow = prior.toBuilder()
                .setJob(jobDef.toBuilder().setRunFlow(jobDef.getRunFlow().toBuilder()
                        .setFlow(jobDef.getRunFlow().getFlow().toBuilder().setObjectId(UUID.randomUUID().toString()))))
                .build();
        var flowError = Assertions.assertThrows(EVersionValidation.class, () -> validator.validateVersion(otherFlow, prior));
        Assertions.assertTrue(flowError.getMessage().contains("flow of a job template cannot change") ||
                flowError.getDetails().getItemsList().stream().anyMatch(i -> i.getDetail().contains("flow of a job template cannot change")));

        var otherType = JobTemplateDefinition.newBuilder()
                .setJob(JobDefinition.newBuilder().setJobType(JobType.RUN_MODEL)
                        .setRunModel(RunModelJob.newBuilder().setModel(jobDef.getRunFlow().getFlow().toBuilder().setObjectType(ObjectType.MODEL))))
                .build();
        var typeError = Assertions.assertThrows(EVersionValidation.class, () -> validator.validateVersion(otherType, prior));
        Assertions.assertTrue(typeError.getDetails().getItemsList().stream().anyMatch(i -> i.getDetail().contains("The job type of a job template cannot change")));
    }
}
