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
package org.finos.tracdap.common.validation.static_;

import org.finos.tracdap.api.JobRequest;
import org.finos.tracdap.api.OrchestratorServiceProto;
import org.finos.tracdap.api.TracErrorItem;
import org.finos.tracdap.common.exception.EInputValidation;
import org.finos.tracdap.common.metadata.MetadataCodec;
import org.finos.tracdap.common.validation.Validator;
import org.finos.tracdap.metadata.*;

import com.google.protobuf.Descriptors;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.UUID;
import java.util.stream.Collectors;


class JobTemplateValidatorTest {

    private static final Validator validator = new Validator();

    private static final Descriptors.ServiceDescriptor ORCHESTRATOR = OrchestratorServiceProto.getDescriptor()
            .findServiceByName("TracOrchestratorApi");

    static TagSelector selector(ObjectType objectType) {

        return TagSelector.newBuilder()
                .setObjectType(objectType)
                .setObjectId(UUID.randomUUID().toString())
                .setObjectVersion(1)
                .setLatestTag(true)
                .build();
    }

    static TagSelector latest(ObjectType objectType) {

        return TagSelector.newBuilder()
                .setObjectType(objectType)
                .setObjectId(UUID.randomUUID().toString())
                .setLatestObject(true)
                .setLatestTag(true)
                .build();
    }

    static JobTemplateDefinition.Builder runFlowTemplate() {

        var job = JobDefinition.newBuilder()
                .setJobType(JobType.RUN_FLOW)
                .setRunFlow(RunFlowJob.newBuilder()
                .setFlow(selector(ObjectType.FLOW))
                .putModels("model_a", selector(ObjectType.MODEL))
                .putParameters("fixed_param", MetadataCodec.encodeValue(1L))
                .putInputs("fixed_input", selector(ObjectType.DATA)));

        return JobTemplateDefinition.newBuilder()
                .setJob(job)
                .putParameters("reporting_date", JobTemplateParameter.newBuilder().setTarget("reporting_date").build())
                .putInputs("portfolio", JobTemplateInput.newBuilder().setTarget("portfolio").build())
                .putModels("scorecard", JobTemplateModel.newBuilder().setTarget("model_b").build());
    }

    static JobTemplateDefinition.Builder runModelTemplate() {

        var job = JobDefinition.newBuilder()
                .setJobType(JobType.RUN_MODEL)
                .setRunModel(RunModelJob.newBuilder()
                .setModel(selector(ObjectType.MODEL)));

        return JobTemplateDefinition.newBuilder()
                .setJob(job)
                .putParameters("reporting_date", JobTemplateParameter.newBuilder().setTarget("reporting_date").build())
                .putInputs("portfolio", JobTemplateInput.newBuilder().setTarget("portfolio").build());
    }

    static JobTemplateDefinition.Builder importTemplate() {

        var capture = CaptureSource.newBuilder()
                .setLocation(ExternalLocation.newBuilder().setStorageKey("landing"))
                .setSchemaSource(CaptureSchemaSource.CAPTURE_SCHEMA_FILE);

        var job = JobDefinition.newBuilder()
                .setJobType(JobType.IMPORT_DATA)
                .setImportData(ImportDataJob.newBuilder()
                .putCaptures("accounts", capture.build()));

        return JobTemplateDefinition.newBuilder()
                .setJob(job)
                .putPaths("accounts_file", JobTemplatePath.newBuilder().setTarget("accounts").build());
    }

    static JobTemplateDefinition.Builder exportTemplate() {

        var placement = PlacementTarget.newBuilder()
                .setDataId(selector(ObjectType.DATA))
                .setLocation(ExternalLocation.newBuilder().setStorageKey("outbound"));

        var job = JobDefinition.newBuilder()
                .setJobType(JobType.EXPORT_DATA)
                .setExportData(ExportDataJob.newBuilder()
                .putPlacements("report", placement.build()));

        return JobTemplateDefinition.newBuilder()
                .setJob(job)
                .putPaths("report_file", JobTemplatePath.newBuilder().setTarget("report").build());
    }

    static ObjectDefinition object(JobTemplateDefinition.Builder template) {

        return ObjectDefinition.newBuilder()
                .setObjectType(ObjectType.JOB_TEMPLATE)
                .setJobTemplate(template)
                .build();
    }

    static void expectValid(JobTemplateDefinition.Builder template) {

        Assertions.assertDoesNotThrow(() -> validator.validateFixedObject(object(template)));
    }

    static void expectError(JobTemplateDefinition.Builder template, String expected) {

        var error = Assertions.assertThrows(EInputValidation.class, () -> validator.validateFixedObject(object(template)));

        var details = error.getDetails().getItemsList().stream()
                .map(TracErrorItem::getDetail)
                .collect(Collectors.toList());

        Assertions.assertTrue(
                details.stream().anyMatch(detail -> detail.contains(expected)),
                String.format("Expected an error containing [%s], got %s", expected, details));
    }

    @Test
    void validTemplates() {

        expectValid(runFlowTemplate());
        expectValid(runModelTemplate());
        expectValid(importTemplate());
        expectValid(exportTemplate());
    }

    @Test
    void jobTypes_importModelAndGroupRefused() {

        var importModel = JobTemplateDefinition.newBuilder().setJob(JobDefinition.newBuilder()
                .setJobType(JobType.IMPORT_MODEL)
                .setImportModel(ImportModelJob.newBuilder().setLanguage("python")));

        expectError(importModel, "A job template cannot hold a [IMPORT_MODEL] job");

        var jobGroup = JobTemplateDefinition.newBuilder().setJob(JobDefinition.newBuilder()
                .setJobType(JobType.JOB_GROUP)
                .setJobGroup(JobGroup.newBuilder()));

        expectError(jobGroup, "A job template cannot hold a [JOB_GROUP] job");
    }

    @Test
    void job_resultIdAndTemplateRefused() {

        var withResult = runFlowTemplate();
        withResult.getJobBuilder().setResultId(selector(ObjectType.RESULT));
        expectError(withResult, "A value cannot be given for [resultId]");

        var withTemplate = runFlowTemplate();
        withTemplate.getJobBuilder().setTemplate(selector(ObjectType.JOB_TEMPLATE));
        expectError(withTemplate, "A value cannot be given for [template]");
    }

    @Test
    void job_priorOutputsAndOutputsRefused() {

        var flowPrior = runFlowTemplate();
        flowPrior.getJobBuilder().getRunFlowBuilder().putPriorOutputs("out", selector(ObjectType.DATA));
        expectError(flowPrior, "A job template cannot hold [priorOutputs]");

        var modelPrior = runModelTemplate();
        modelPrior.getJobBuilder().getRunModelBuilder().putPriorOutputs("out", selector(ObjectType.DATA));
        expectError(modelPrior, "A job template cannot hold [priorOutputs]");

        var flowOutputs = runFlowTemplate();
        flowOutputs.getJobBuilder().getRunFlowBuilder().putOutputs("out", selector(ObjectType.DATA));
        expectError(flowOutputs, "A job template cannot hold [outputs]");
    }

    @Test
    void job_contextPartWithoutContextRefused() {

        var template = runFlowTemplate();
        template.getJobBuilder().setContextPart("slot_a");
        expectError(template, "unless a context is given");

        var withContext = runFlowTemplate();
        withContext.getJobBuilder().setContext(selector(ObjectType.CUSTOM)).setContextPart("slot_a");
        expectValid(withContext);
    }

    @Test
    void job_latestSelectorsRefused() {

        var latestFlow = runFlowTemplate();
        latestFlow.getJobBuilder().getRunFlowBuilder().setFlow(latest(ObjectType.FLOW));
        expectError(latestFlow, "explicit");

        var latestModel = runModelTemplate();
        latestModel.getJobBuilder().getRunModelBuilder().setModel(latest(ObjectType.MODEL));
        expectError(latestModel, "explicit");

        var latestNode = runFlowTemplate();
        latestNode.getJobBuilder().getRunFlowBuilder().putModels("model_a", latest(ObjectType.MODEL));
        expectError(latestNode, "explicit");

        var latestInput = runFlowTemplate();
        latestInput.getJobBuilder().getRunFlowBuilder().putInputs("fixed_input", latest(ObjectType.DATA));
        expectError(latestInput, "explicit");

        var latestContext = runFlowTemplate();
        latestContext.getJobBuilder().setContext(latest(ObjectType.CUSTOM));
        expectError(latestContext, "explicit");
    }

    @Test
    void arguments_nameInTwoMapsRefused() {

        var template = runFlowTemplate()
                .putInputs("reporting_date", JobTemplateInput.newBuilder().setTarget("other_input").build());

        expectError(template, "Argument name [reporting_date] is used in both");
    }

    @Test
    void arguments_targetFixedInJobRefused() {

        var param = runFlowTemplate()
                .putParameters("fixed", JobTemplateParameter.newBuilder().setTarget("fixed_param").build());
        expectError(param, "The parameter [fixed_param] has a fixed value in the job");

        var input = runFlowTemplate()
                .putInputs("fixed", JobTemplateInput.newBuilder().setTarget("fixed_input").build());
        expectError(input, "The input [fixed_input] has a fixed value in the job");

        var model = runFlowTemplate()
                .putModels("fixed", JobTemplateModel.newBuilder().setTarget("model_a").build());
        expectError(model, "The model [model_a] has a fixed value in the job");
    }

    @Test
    void arguments_sameTargetTwiceRefused() {

        var template = runFlowTemplate()
                .putInputs("portfolio_2", JobTemplateInput.newBuilder().setTarget("portfolio").build());

        expectError(template, "both target [portfolio]");
    }

    @Test
    void arguments_kindsByJobType() {

        var modelOnRunModel = runModelTemplate()
                .putModels("scorecard", JobTemplateModel.newBuilder().setTarget("model_b").build());
        expectError(modelOnRunModel, "A [RUN_MODEL] job template cannot have model arguments");

        var paramOnImport = importTemplate()
                .putParameters("reporting_date", JobTemplateParameter.newBuilder().setTarget("reporting_date").build());
        expectError(paramOnImport, "A [IMPORT_DATA] job template cannot have parameter arguments");

        var inputOnExport = exportTemplate()
                .putInputs("portfolio", JobTemplateInput.newBuilder().setTarget("portfolio").build());
        expectError(inputOnExport, "A [EXPORT_DATA] job template cannot have input arguments");

        var pathOnRunFlow = runFlowTemplate()
                .putPaths("file", JobTemplatePath.newBuilder().setTarget("x").build());
        expectError(pathOnRunFlow, "A [RUN_FLOW] job template cannot have path arguments");
    }

    @Test
    void arguments_optionalParameterNeedsDefault() {

        var noDefault = runFlowTemplate()
                .putParameters("scale", JobTemplateParameter.newBuilder().setTarget("scale").setOptional(true).build());
        expectError(noDefault, "defaultValue");

        var withDefault = runFlowTemplate()
                .putParameters("scale", JobTemplateParameter.newBuilder().setTarget("scale").setOptional(true)
                .setDefaultValue(MetadataCodec.encodeValue(1.0)).build());
        expectValid(withDefault);
    }

    @Test
    void arguments_defaultOnRequiredArgumentRefused() {

        var template = runFlowTemplate()
                .putInputs("extra", JobTemplateInput.newBuilder().setTarget("extra")
                .setDefaultValue(selector(ObjectType.DATA)).build());

        expectError(template, "unless the argument is optional");
    }

    @Test
    void arguments_defaultWrongKindOrLatestRefused() {

        var wrongKind = runFlowTemplate()
                .putInputs("extra", JobTemplateInput.newBuilder().setTarget("extra").setOptional(true)
                .setDefaultValue(selector(ObjectType.MODEL)).build());
        expectError(wrongKind, "Wrong object type");

        var latestDefault = runFlowTemplate()
                .putModels("extra", JobTemplateModel.newBuilder().setTarget("model_c").setOptional(true)
                .setDefaultValue(latest(ObjectType.MODEL)).build());
        expectError(latestDefault, "explicit");
    }

    @Test
    void arguments_restriction() {

        var objectId = UUID.randomUUID().toString();

        var restricted = runFlowTemplate()
                .putInputs("extra", JobTemplateInput.newBuilder().setTarget("extra").setObjectId(objectId).build());
        expectValid(restricted);

        var badId = runFlowTemplate()
                .putInputs("extra", JobTemplateInput.newBuilder().setTarget("extra").setObjectId("not_a_uuid").build());
        expectError(badId, "not_a_uuid");

        var defaultElsewhere = runFlowTemplate()
                .putInputs("extra", JobTemplateInput.newBuilder().setTarget("extra").setObjectId(objectId)
                .setOptional(true).setDefaultValue(selector(ObjectType.DATA)).build());
        expectError(defaultElsewhere, "must be a version of the restricted object");
    }

    @Test
    void arguments_pathMustTargetOpenCapture() {

        var noSuchCapture = importTemplate()
                .putPaths("other", JobTemplatePath.newBuilder().setTarget("missing").build());
        expectError(noSuchCapture, "[missing] is not one");

        var fixedPath = importTemplate();
        fixedPath.getJobBuilder().getImportDataBuilder().putCaptures("fixed", CaptureSource.newBuilder()
                .setLocation(ExternalLocation.newBuilder().setStorageKey("landing").setStoragePath("fixed.csv"))
                .setSchemaSource(CaptureSchemaSource.CAPTURE_SCHEMA_DECLARED)
                .setSchemaId(selector(ObjectType.SCHEMA))
                .build());
        fixedPath.putPaths("fixed_file", JobTemplatePath.newBuilder().setTarget("fixed").build());
        expectError(fixedPath, "[fixed] is not one");
    }

    @Test
    void submittedJob_templateRefused() {

        var job = JobDefinition.newBuilder()
                .setJobType(JobType.RUN_MODEL)
                .setRunModel(RunModelJob.newBuilder().setModel(selector(ObjectType.MODEL)))
                .setTemplate(selector(ObjectType.JOB_TEMPLATE))
                .build();

        var request = JobRequest.newBuilder().setTenant("ACME_CORP").setJob(job).build();

        for (var method : new String[] {"submitJob", "validateJob"}) {

            var descriptor = ORCHESTRATOR.findMethodByName(method);
            var error = Assertions.assertThrows(EInputValidation.class, () -> validator.validateFixedMethod(request, descriptor));
            var details = error.getDetails().getItemsList().stream().map(TracErrorItem::getDetail).collect(Collectors.toList());
            Assertions.assertTrue(details.contains("A value cannot be given for [template]"), details.toString());

            var withoutTemplate = request.toBuilder().setJob(job.toBuilder().clearTemplate()).build();
            Assertions.assertDoesNotThrow(() -> validator.validateFixedMethod(withoutTemplate, descriptor));
        }
    }

    @Test
    void storedJob_templateOptional() {

        var job = JobDefinition.newBuilder()
                .setJobType(JobType.RUN_MODEL)
                .setRunModel(RunModelJob.newBuilder().setModel(selector(ObjectType.MODEL)))
                .setResultId(selector(ObjectType.RESULT))
                .build();

        var withoutTemplate = ObjectDefinition.newBuilder().setObjectType(ObjectType.JOB).setJob(job).build();
        Assertions.assertDoesNotThrow(() -> validator.validateFixedObject(withoutTemplate));

        var withTemplate = ObjectDefinition.newBuilder().setObjectType(ObjectType.JOB)
                .setJob(job.toBuilder().setTemplate(selector(ObjectType.JOB_TEMPLATE)))
                .build();
        Assertions.assertDoesNotThrow(() -> validator.validateFixedObject(withTemplate));

        var latestTemplate = ObjectDefinition.newBuilder().setObjectType(ObjectType.JOB)
                .setJob(job.toBuilder().setTemplate(latest(ObjectType.JOB_TEMPLATE)))
                .build();
        Assertions.assertThrows(EInputValidation.class, () -> validator.validateFixedObject(latestTemplate));
    }
}
