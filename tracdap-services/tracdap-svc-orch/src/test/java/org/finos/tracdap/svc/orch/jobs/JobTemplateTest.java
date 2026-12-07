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
import org.finos.tracdap.metadata.RunModelJob;
import org.finos.tracdap.svc.admin.TracAdminService;
import org.finos.tracdap.svc.data.TracDataService;
import org.finos.tracdap.svc.meta.TracMetadataService;
import org.finos.tracdap.svc.orch.TracOrchestratorService;
import org.finos.tracdap.svc.orch.test.TestJobHooks;
import org.finos.tracdap.test.helpers.GitHelpers;
import org.finos.tracdap.test.helpers.PlatformTest;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.ProtoUtils;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.function.Executable;

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;


@Tag("integration")
@Tag("int-e2e")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class JobTemplateTest {

    private static final String TEST_TENANT = "ACME_CORP";
    private static final String E2E_CONFIG = "config/trac-e2e.yaml";
    private static final String E2E_TENANTS = "config/trac-e2e-tenants.yaml";
    private static final String EXTERNAL_STORAGE_KEY = "TEST_EXTERNAL_STORAGE";

    private static final SchemaDefinition ROUND_TRIP_SCHEMA = SchemaDefinition.newBuilder()
            .setSchemaType(SchemaType.TABLE)
            .setTable(TableSchema.newBuilder()
                    .addFields(field("boolean_field", BasicType.BOOLEAN, 0))
                    .addFields(field("integer_field", BasicType.INTEGER, 1))
                    .addFields(field("float_field", BasicType.FLOAT, 2))
                    .addFields(field("decimal_field", BasicType.DECIMAL, 3))
                    .addFields(field("string_field", BasicType.STRING, 4))
                    .addFields(field("categorical_field", BasicType.STRING, 5).setCategorical(true))
                    .addFields(field("date_field", BasicType.DATE, 6))
                    .addFields(field("datetime_field", BasicType.DATETIME, 7)))
            .build();

    private static final String ROUND_TRIP_CSV =
            "boolean_field,integer_field,float_field,decimal_field,string_field,categorical_field,date_field,datetime_field\n" +
            "true,1,1.5,1.5,a,A,2026-01-01,2026-01-01T00:00:00\n";

    private static final SchemaDefinition OTHER_SCHEMA = SchemaDefinition.newBuilder()
            .setSchemaType(SchemaType.TABLE)
            .setTable(TableSchema.newBuilder().addFields(field("something_else", BasicType.STRING, 0)))
            .build();

    private static final io.grpc.Metadata.Key<TracErrorDetails> TRAC_ERROR_DETAILS_KEY = io.grpc.Metadata.Key.of(
            "trac-error-details-bin", ProtoUtils.metadataMarshaller(TracErrorDetails.getDefaultInstance()));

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

    static TagHeader modelId;
    static TagHeader otherModelId;
    static TagHeader inputDataId;
    static TagHeader otherDataId;
    static TagHeader contextId;

    static TagHeader restrictedV1;
    static TagHeader restrictedV2;
    static TagHeader openTemplate;

    static TagHeader launchedJob;
    static TagHeader launchedOutput;

    @Test @Order(101)
    void importModel() throws Exception {

        var modelStub = ModelDefinition.newBuilder()
                .setLanguage("python")
                .setRepository("TRAC_LOCAL_REPO")
                .setPath("tracdap-services/tracdap-svc-orch/src/test/resources")
                .setEntryPoint("data_round_trip.DataRoundTripModel")
                .setVersion(GitHelpers.getCurrentCommit())
                .build();

        modelId = Helpers.doModelImport(platform, TEST_TENANT, modelStub, List.of(), List.of()).getHeader();
        otherModelId = Helpers.doModelImport(platform, TEST_TENANT, modelStub, List.of(), List.of()).getHeader();
    }

    @Test @Order(102)
    void saveData() {

        inputDataId = platform.dataClientBlocking().createSmallDataset(DataWriteRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setSchema(ROUND_TRIP_SCHEMA)
                .setFormat("text/csv")
                .setContent(ByteString.copyFromUtf8(ROUND_TRIP_CSV))
                .build());

        otherDataId = platform.dataClientBlocking().createSmallDataset(DataWriteRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setSchema(OTHER_SCHEMA)
                .setFormat("text/csv")
                .setContent(ByteString.copyFromUtf8("something_else\nx\n"))
                .build());
    }

    @Test @Order(103)
    void createContext() {

        contextId = platform.metaClientBlocking().createObject(MetadataWriteRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setObjectType(ObjectType.CUSTOM)
                .setDefinition(ObjectDefinition.newBuilder()
                        .setObjectType(ObjectType.CUSTOM)
                        .setCustom(CustomDefinition.newBuilder()
                                .setCustomSchemaType("test_job_context")
                                .setCustomSchemaVersion(1)
                                .setCustomData(ByteString.copyFromUtf8("{}"))))
                .build());
    }

    @Test @Order(201)
    void createTemplate() {

        restrictedV1 = platform.orchClientBlocking().createJobTemplate(templateRequest(restrictedTemplate("Data framework")).build());

        var tag = readObject(MetadataUtil.selectorFor(restrictedV1));

        Assertions.assertEquals(ObjectType.JOB_TEMPLATE, tag.getHeader().getObjectType());
        Assertions.assertEquals(1, tag.getHeader().getObjectVersion());
        Assertions.assertEquals("RUN_MODEL", MetadataCodec.decodeStringValue(tag.getAttrsOrThrow(MetadataConstants.TRAC_TEMPLATE_JOB_TYPE_ATTR)));
        Assertions.assertEquals("Round trip", MetadataCodec.decodeStringValue(tag.getAttrsOrThrow("template_name")));
        Assertions.assertEquals(restrictedTemplate("Data framework"), tag.getDefinition().getJobTemplate());

        openTemplate = platform.orchClientBlocking().createJobTemplate(templateRequest(openTemplateDef()).build());
    }

    @Test @Order(202)
    void createTemplate_notThroughMetadataApi() {

        var create = templateRequest(openTemplateDef()).build();
        expectError(Status.Code.PERMISSION_DENIED, "", () -> platform.metaClientBlocking().createObject(create));

        var update = templateRequest(openTemplateDef()).setPriorVersion(MetadataUtil.selectorFor(openTemplate)).build();
        expectError(Status.Code.PERMISSION_DENIED, "", () -> platform.metaClientBlocking().updateObject(update));
    }

    @Test @Order(203)
    void createTemplate_refused() {

        var orchClient = platform.orchClientBlocking();

        var missingModel = restrictedTemplate("x").toBuilder();
        missingModel.getJobBuilder().getRunModelBuilder().setModel(MetadataUtil.selectorFor(
                modelId.toBuilder().setObjectId(java.util.UUID.randomUUID().toString()).build()));
        expectError(Status.Code.FAILED_PRECONDITION, "could not be found",
                () -> orchClient.createJobTemplate(templateRequest(missingModel.build()).build()));

        var badTarget = openTemplateDef().toBuilder()
                .putParameters("x", JobTemplateParameter.newBuilder().setTarget("not_a_param").build())
                .build();
        expectError(Status.Code.FAILED_PRECONDITION, "Argument [x] targets parameter [not_a_param], which the model does not have",
                () -> orchClient.createJobTemplate(templateRequest(badTarget).build()));

        var wrongType = templateRequest(openTemplateDef()).setObjectType(ObjectType.FLOW).build();
        expectError(Status.Code.INVALID_ARGUMENT, "JOB_TEMPLATE", () -> orchClient.createJobTemplate(wrongType));

        var fixedResult = openTemplateDef().toBuilder();
        fixedResult.getJobBuilder().getRunModelBuilder().putOutputs("round_trip_output", MetadataUtil.selectorFor(inputDataId));
        expectError(Status.Code.INVALID_ARGUMENT, "A job template cannot hold [outputs]",
                () -> orchClient.createJobTemplate(templateRequest(fixedResult.build()).build()));

        var withContext = openTemplateDef().toBuilder();
        withContext.getJobBuilder().setContext(MetadataUtil.selectorFor(contextId));
        expectError(Status.Code.INVALID_ARGUMENT, "A value cannot be given for [context]",
                () -> orchClient.createJobTemplate(templateRequest(withContext.build()).build()));
    }

    @Test @Order(204)
    void updateTemplate() {

        var orchClient = platform.orchClientBlocking();

        restrictedV2 = orchClient.updateJobTemplate(templateRequest(restrictedTemplate("Data framework, version 2"))
                .setPriorVersion(MetadataUtil.selectorFor(restrictedV1))
                .build());

        Assertions.assertEquals(2, restrictedV2.getObjectVersion());

        // A different model is a new template
        var otherModel = restrictedTemplate("x").toBuilder();
        otherModel.getJobBuilder().getRunModelBuilder().setModel(MetadataUtil.selectorFor(otherModelId));
        expectError(Status.Code.FAILED_PRECONDITION, "The model of a job template cannot change",
                () -> orchClient.updateJobTemplate(templateRequest(otherModel.build())
                        .setPriorVersion(MetadataUtil.selectorFor(restrictedV2)).build()));

        // Tag-only changes use the ordinary metadata API, without a new version
        var tagHeader = platform.metaClientBlocking().updateTag(MetadataWriteRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setObjectType(ObjectType.JOB_TEMPLATE)
                .setPriorVersion(MetadataUtil.selectorFor(restrictedV2))
                .addTagUpdates(TagUpdate.newBuilder().setAttrName("template_name").setValue(MetadataCodec.encodeValue("Round trip, renamed")))
                .build());

        Assertions.assertEquals(2, tagHeader.getObjectVersion());
        Assertions.assertEquals(2, tagHeader.getTagVersion());
    }

    @Test @Order(205)
    void searchTemplates() {

        var results = platform.metaClientBlocking().search(MetadataSearchRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setSearchParams(SearchParameters.newBuilder()
                        .setObjectType(ObjectType.JOB_TEMPLATE)
                        .setSearch(SearchExpression.newBuilder().setTerm(SearchTerm.newBuilder()
                                .setAttrName(MetadataConstants.TRAC_TEMPLATE_JOB_TYPE_ATTR)
                                .setAttrType(BasicType.STRING)
                                .setOperator(SearchOperator.EQ)
                                .setSearchValue(MetadataCodec.encodeValue("RUN_MODEL")))))
                .build())
                .getSearchResultList();

        var ids = results.stream().map(t -> t.getHeader().getObjectId()).collect(Collectors.toSet());
        Assertions.assertTrue(ids.contains(restrictedV1.getObjectId()));
        Assertions.assertTrue(ids.contains(openTemplate.getObjectId()));
    }

    @Test @Order(301)
    void launchJob() {

        TestJobHooks.VALIDATIONS.clear();

        var request = launchRequest(restrictedV1)
                .setContext(MetadataUtil.selectorFor(contextId))
                .setContextPart("slot_a")
                .build();

        var status = platform.orchClientBlocking().launchJob(request);
        launchedJob = status.getJobId();

        var finalStatus = Helpers.waitForJob(platform.orchClientBlocking(), TEST_TENANT, launchedJob);
        Assertions.assertEquals(JobStatusCode.SUCCEEDED, finalStatus.getStatusCode());

        var jobTag = readLatest(launchedJob);
        var job = jobTag.getDefinition().getJob();

        // An ordinary job, built from the template and its arguments
        Assertions.assertEquals(JobType.RUN_MODEL, job.getJobType());
        Assertions.assertEquals(MetadataUtil.selectorFor(modelId), job.getRunModel().getModel());
        Assertions.assertEquals(MetadataCodec.encodeValue("pandas"), job.getRunModel().getParametersOrThrow("data_framework"));
        Assertions.assertEquals(MetadataUtil.selectorFor(inputDataId), job.getRunModel().getInputsOrThrow("round_trip_input"));
        Assertions.assertEquals(templateSelector(restrictedV1), job.getTemplate());
        Assertions.assertEquals(MetadataUtil.selectorFor(contextId), job.getContext());
        Assertions.assertEquals("slot_a", job.getContextPart());

        checkTemplate(jobTag, restrictedV1);
        checkContext(jobTag);
        Assertions.assertEquals("2026-11", MetadataCodec.decodeStringValue(jobTag.getAttrsOrThrow("atlas_cycle")));

        // The launching principal is the job's creator, as for the template they created
        var templateTag = readObject(MetadataUtil.selectorFor(restrictedV1));
        Assertions.assertEquals(
                templateTag.getAttrsOrThrow(MetadataConstants.TRAC_CREATE_USER_ID),
                jobTag.getAttrsOrThrow(MetadataConstants.TRAC_CREATE_USER_ID));

        var outputs = searchByTemplate(restrictedV1.getObjectId());
        var dataOutputs = outputs.stream().filter(t -> t.getHeader().getObjectType() == ObjectType.DATA).collect(Collectors.toList());
        Assertions.assertEquals(1, dataOutputs.size());

        launchedOutput = dataOutputs.get(0).getHeader();
        checkTemplate(readLatest(launchedOutput), restrictedV1);
        checkContext(readLatest(launchedOutput));

        // The job validation hook sees the template and the context, both in the metadata bundle
        var validation = TestJobHooks.VALIDATIONS.stream()
                .filter(v -> v.definition().hasTemplate())
                .findFirst()
                .orElseThrow();

        Assertions.assertTrue(validation.metadata().hasObject(validation.definition().getTemplate()));
        Assertions.assertEquals(ObjectType.JOB_TEMPLATE, validation.metadata().getObject(validation.definition().getTemplate()).getObjectType());
        Assertions.assertEquals(MetadataUtil.selectorFor(contextId), validation.definition().getContext());
        Assertions.assertTrue(validation.metadata().hasObject(validation.definition().getContext()));
    }

    @Test @Order(302)
    void launchJob_templateVersion() {

        TestJobHooks.VALIDATIONS.clear();

        // The template has been renamed with a tag-only update since version 2 was saved
        var status = platform.orchClientBlocking().launchJob(launchRequest(restrictedV2).build());
        Helpers.waitForJob(platform.orchClientBlocking(), TEST_TENANT, status.getJobId());

        var jobTag = readLatest(status.getJobId());
        checkTemplate(jobTag, restrictedV2);
        Assertions.assertEquals(templateSelector(restrictedV2), jobTag.getDefinition().getJob().getTemplate());

        // The job validation hook sees the template's current tag
        var validation = TestJobHooks.VALIDATIONS.stream().filter(v -> v.definition().hasTemplate()).findFirst().orElseThrow();
        var templateTag = validation.metadata().getTags().get(MetadataUtil.objectKey(
                validation.metadata().getObjectMapping().get(MetadataUtil.objectKey(validation.definition().getTemplate()))));

        Assertions.assertEquals(2, templateTag.getHeader().getTagVersion());
        Assertions.assertEquals("Round trip, renamed", MetadataCodec.decodeStringValue(templateTag.getAttrsOrThrow("template_name")));
    }

    @Test @Order(308)
    void launchJob_fixedTagRefused() {

        var firstTag = MetadataUtil.selectorFor(restrictedV2).toBuilder().setTagVersion(1).build();
        var orchClient = platform.orchClientBlocking();

        expectError(Status.Code.INVALID_ARGUMENT, "must refer to the latest tag version",
                () -> orchClient.launchJob(launchRequest(restrictedV2).setTemplate(firstTag).build()));

        expectError(Status.Code.INVALID_ARGUMENT, "must refer to the latest tag version",
                () -> orchClient.validateLaunch(launchRequest(restrictedV2).setTemplate(firstTag).build()));
    }

    @Test @Order(303)
    void validateLaunch() {

        var status = platform.orchClientBlocking().validateLaunch(launchRequest(restrictedV1).build());

        Assertions.assertEquals(JobStatusCode.VALIDATED, status.getStatusCode());
        Assertions.assertFalse(status.hasJobId());
    }

    @Test @Order(304)
    void launchJob_refused() {

        var orchClient = platform.orchClientBlocking();

        for (var launch : List.<java.util.function.Function<JobLaunchRequest, JobStatus>>of(orchClient::launchJob, orchClient::validateLaunch)) {

            expectError(Status.Code.FAILED_PRECONDITION, "Job type [RUN_FLOW] does not match the job template, which is [RUN_MODEL]",
                    () -> launch.apply(launchRequest(restrictedV1).setJobType(JobType.RUN_FLOW).build()));

            expectError(Status.Code.FAILED_PRECONDITION, "Missing required argument [framework]",
                    () -> launch.apply(launchRequest(restrictedV1).removeParameters("framework").build()));

            expectError(Status.Code.FAILED_PRECONDITION, "Argument [portfolio] must be a version of object",
                    () -> launch.apply(launchRequest(restrictedV1).putInputs("portfolio", MetadataUtil.selectorFor(otherDataId)).build()));

            expectError(Status.Code.INVALID_ARGUMENT, "explicit",
                    () -> launch.apply(launchRequest(restrictedV1).putInputs("portfolio", MetadataUtil.selectorForLatest(inputDataId)).build()));

            expectError(Status.Code.INVALID_ARGUMENT, "explicit",
                    () -> launch.apply(launchRequest(restrictedV1).setTemplate(MetadataUtil.selectorForLatest(restrictedV1)).build()));

            expectError(Status.Code.INVALID_ARGUMENT, "unless a context is given",
                    () -> launch.apply(launchRequest(restrictedV1).setContextPart("slot_a").build()));

            expectError(Status.Code.INVALID_ARGUMENT, "explicit",
                    () -> launch.apply(launchRequest(restrictedV1).setContext(MetadataUtil.selectorForLatest(contextId)).build()));

            expectError(Status.Code.INVALID_ARGUMENT, "CUSTOM",
                    () -> launch.apply(launchRequest(restrictedV1).setContext(MetadataUtil.selectorFor(inputDataId)).build()));

            // The built job gets the full job validation, reported against the argument: here the dataset does not fit the model's input
            expectErrorParts(Status.Code.FAILED_PRECONDITION,
                    () -> launch.apply(launchRequest(openTemplate).putInputs("portfolio", MetadataUtil.selectorFor(otherDataId)).build()),
                    "Argument [portfolio]: ", "is not available in the supplied dataset");
        }
    }

    @Test @Order(305)
    void submitJob_templateRefused() {

        var job = JobDefinition.newBuilder()
                .setJobType(JobType.RUN_MODEL)
                .setRunModel(RunModelJob.newBuilder()
                        .setModel(MetadataUtil.selectorFor(modelId))
                        .putParameters("data_framework", MetadataCodec.encodeValue("pandas"))
                        .putInputs("round_trip_input", MetadataUtil.selectorFor(inputDataId)))
                .setTemplate(MetadataUtil.selectorFor(restrictedV1));

        var request = JobRequest.newBuilder().setTenant(TEST_TENANT).setJob(job).build();

        expectError(Status.Code.INVALID_ARGUMENT, "template", () -> platform.orchClientBlocking().submitJob(request));
        expectError(Status.Code.INVALID_ARGUMENT, "template", () -> platform.orchClientBlocking().validateJob(request));
    }

    @Test @Order(306)
    void templateNotCarriedToNewOutputVersion() {

        var job = JobDefinition.newBuilder()
                .setJobType(JobType.RUN_MODEL)
                .setRunModel(RunModelJob.newBuilder()
                        .setModel(MetadataUtil.selectorFor(modelId))
                        .putParameters("data_framework", MetadataCodec.encodeValue("pandas"))
                        .putInputs("round_trip_input", MetadataUtil.selectorFor(inputDataId))
                        .putPriorOutputs("round_trip_output", MetadataUtil.selectorFor(launchedOutput)));

        var jobId = Helpers.startJob(platform.orchClientBlocking(), JobRequest.newBuilder().setTenant(TEST_TENANT).setJob(job).build()).getJobId();
        Helpers.waitForJob(platform.orchClientBlocking(), TEST_TENANT, jobId);

        var outputTag = readLatest(launchedOutput);

        Assertions.assertEquals(2, outputTag.getHeader().getObjectVersion());
        Assertions.assertFalse(outputTag.containsAttrs(MetadataConstants.TRAC_JOB_TEMPLATE_ATTR));
        Assertions.assertFalse(outputTag.containsAttrs(MetadataConstants.TRAC_JOB_TEMPLATE_VERSION_ATTR));

        // The launched version keeps its template
        checkTemplate(readObject(MetadataUtil.selectorFor(launchedOutput)), restrictedV1);
    }

    @Test @Order(307)
    void launchJob_noContextUnlessSupplied() {

        var status = platform.orchClientBlocking().launchJob(launchRequest(openTemplate).build());
        var finalStatus = Helpers.waitForJob(platform.orchClientBlocking(), TEST_TENANT, status.getJobId());

        Assertions.assertEquals(JobStatusCode.SUCCEEDED, finalStatus.getStatusCode());

        var jobTag = readLatest(status.getJobId());
        Assertions.assertFalse(jobTag.getDefinition().getJob().hasContext());
        Assertions.assertFalse(jobTag.containsAttrs(MetadataConstants.TRAC_JOB_CONTEXT_ATTR));
        checkTemplate(jobTag, openTemplate);
    }

    @Test @Order(401)
    void importTemplate_pathCheckedAtLaunch() {

        var capture = CaptureSource.newBuilder()
                .setLocation(ExternalLocation.newBuilder().setStorageKey(EXTERNAL_STORAGE_KEY))
                .setSchemaSource(CaptureSchemaSource.CAPTURE_SCHEMA_FILE);

        var template = JobTemplateDefinition.newBuilder()
                .setJob(JobDefinition.newBuilder()
                        .setJobType(JobType.IMPORT_DATA)
                        .setImportData(org.finos.tracdap.metadata.ImportDataJob.newBuilder().putCaptures("accounts", capture.build())))
                .putPaths("accounts_file", JobTemplatePath.newBuilder().setTarget("accounts").build())
                .build();

        var orchClient = platform.orchClientBlocking();
        var templateId = orchClient.createJobTemplate(templateRequest(template).build());

        var launch = JobLaunchRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setTemplate(templateSelector(templateId))
                .setJobType(JobType.IMPORT_DATA);

        // The launched job gets the checks of a storage path that depend on the path itself

        expectErrorParts(Status.Code.INVALID_ARGUMENT,
                () -> orchClient.validateLaunch(launch.clone().putPaths("accounts_file", "landing/accounts.txt").build()),
                "Argument [accounts_file]: ", "is not a supported data file");

        expectError(Status.Code.INVALID_ARGUMENT, "A CSV file has no schema of its own",
                () -> orchClient.launchJob(launch.clone().putPaths("accounts_file", "landing/accounts.csv").build()));

        expectError(Status.Code.INVALID_ARGUMENT, "A [IMPORT_DATA] job template cannot have parameter arguments",
                () -> orchClient.createJobTemplate(templateRequest(template.toBuilder()
                        .putParameters("x", JobTemplateParameter.newBuilder().setTarget("x").build()).build()).build()));
    }

    @Test @Order(402)
    void exportTemplate_launched() throws Exception {

        var externalStorageDir = platform.workingDir().resolve("external_storage");
        Files.createDirectories(externalStorageDir);

        var placement = PlacementTarget.newBuilder()
                .setDataId(MetadataUtil.selectorFor(inputDataId))
                .setLocation(ExternalLocation.newBuilder().setStorageKey(EXTERNAL_STORAGE_KEY));

        var template = JobTemplateDefinition.newBuilder()
                .setJob(JobDefinition.newBuilder()
                        .setJobType(JobType.EXPORT_DATA)
                        .setExportData(org.finos.tracdap.metadata.ExportDataJob.newBuilder()
                                .putPlacements("round_trip", placement.build())
                                .putPlacements("round_trip_copy", placement.build())))
                .putPaths("report_file", JobTemplatePath.newBuilder().setTarget("round_trip").build())
                .putPaths("copy_file", JobTemplatePath.newBuilder().setTarget("round_trip_copy").setOptional(true).build())
                .build();

        var orchClient = platform.orchClientBlocking();
        var templateId = orchClient.createJobTemplate(templateRequest(template).build());

        var launch = JobLaunchRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setTemplate(templateSelector(templateId))
                .setJobType(JobType.EXPORT_DATA)
                .putPaths("report_file", "template_exports/round_trip.csv")
                .build();

        var status = orchClient.launchJob(launch);
        var finalStatus = Helpers.waitForJob(orchClient, TEST_TENANT, status.getJobId());
        Assertions.assertEquals(JobStatusCode.SUCCEEDED, finalStatus.getStatusCode());

        // The path argument fills its placement, the optional one left out drops its placement from the job
        var jobTag = readLatest(status.getJobId());
        var exportData = jobTag.getDefinition().getJob().getExportData();

        Assertions.assertEquals("template_exports/round_trip.csv",
                exportData.getPlacementsOrThrow("round_trip").getLocation().getStoragePath());
        Assertions.assertFalse(exportData.containsPlacements("round_trip_copy"));
        checkTemplate(jobTag, templateId);

        Assertions.assertTrue(Files.exists(externalStorageDir.resolve("template_exports/round_trip.csv")));
        try (var placed = Files.list(externalStorageDir.resolve("template_exports"))) {
            Assertions.assertEquals(1, placed.count());
        }
    }

    private static JobTemplateDefinition restrictedTemplate(String frameworkLabel) {

        return JobTemplateDefinition.newBuilder()
                .setJob(JobDefinition.newBuilder()
                        .setJobType(JobType.RUN_MODEL)
                        .setRunModel(RunModelJob.newBuilder().setModel(MetadataUtil.selectorFor(modelId))))
                .putParameters("framework", JobTemplateParameter.newBuilder().setTarget("data_framework").setLabel(frameworkLabel).build())
                .putInputs("portfolio", JobTemplateInput.newBuilder().setTarget("round_trip_input").setObjectId(inputDataId.getObjectId()).build())
                .build();
    }

    private static JobTemplateDefinition openTemplateDef() {

        return JobTemplateDefinition.newBuilder()
                .setJob(JobDefinition.newBuilder()
                        .setJobType(JobType.RUN_MODEL)
                        .setRunModel(RunModelJob.newBuilder()
                                .setModel(MetadataUtil.selectorFor(modelId))
                                .putParameters("data_framework", MetadataCodec.encodeValue("pandas"))))
                .putInputs("portfolio", JobTemplateInput.newBuilder().setTarget("round_trip_input").build())
                .build();
    }

    private static MetadataWriteRequest.Builder templateRequest(JobTemplateDefinition template) {

        return MetadataWriteRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setObjectType(ObjectType.JOB_TEMPLATE)
                .setDefinition(ObjectDefinition.newBuilder().setObjectType(ObjectType.JOB_TEMPLATE).setJobTemplate(template))
                .addTagUpdates(TagUpdate.newBuilder().setAttrName("template_name").setValue(MetadataCodec.encodeValue("Round trip")));
    }

    private static TagSelector templateSelector(TagHeader template) {
        return MetadataUtil.selectorFor(template, false, true);
    }

    private static JobLaunchRequest.Builder launchRequest(TagHeader template) {

        var request = JobLaunchRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setTemplate(templateSelector(template))
                .setJobType(JobType.RUN_MODEL)
                .putInputs("portfolio", MetadataUtil.selectorFor(inputDataId))
                .addJobAttrs(TagUpdate.newBuilder().setAttrName("atlas_cycle").setValue(MetadataCodec.encodeValue("2026-11")));

        if (!template.getObjectId().equals(openTemplate == null ? "" : openTemplate.getObjectId()))
            request.putParameters("framework", MetadataCodec.encodeValue("pandas"));

        return request;
    }

    private static void checkContext(org.finos.tracdap.metadata.Tag tag) {

        Assertions.assertEquals(
                contextId.getObjectId(),
                MetadataCodec.decodeStringValue(tag.getAttrsOrThrow(MetadataConstants.TRAC_JOB_CONTEXT_ATTR)),
                MetadataUtil.objectKey(tag.getHeader()));

        Assertions.assertEquals(
                "slot_a",
                MetadataCodec.decodeStringValue(tag.getAttrsOrThrow(MetadataConstants.TRAC_JOB_CONTEXT_PART_ATTR)),
                MetadataUtil.objectKey(tag.getHeader()));
    }

    private static void checkTemplate(org.finos.tracdap.metadata.Tag tag, TagHeader template) {

        Assertions.assertEquals(
                template.getObjectId(),
                MetadataCodec.decodeStringValue(tag.getAttrsOrThrow(MetadataConstants.TRAC_JOB_TEMPLATE_ATTR)),
                MetadataUtil.objectKey(tag.getHeader()));

        Assertions.assertEquals(
                template.getObjectVersion(),
                MetadataCodec.decodeIntegerValue(tag.getAttrsOrThrow(MetadataConstants.TRAC_JOB_TEMPLATE_VERSION_ATTR)),
                MetadataUtil.objectKey(tag.getHeader()));
    }

    private static List<org.finos.tracdap.metadata.Tag> searchByTemplate(String templateId) {

        var results = new ArrayList<org.finos.tracdap.metadata.Tag>();

        for (var objectType : List.of(ObjectType.DATA, ObjectType.FILE)) {
            results.addAll(platform.metaClientBlocking().search(MetadataSearchRequest.newBuilder()
                    .setTenant(TEST_TENANT)
                    .setSearchParams(SearchParameters.newBuilder()
                            .setObjectType(objectType)
                            .setSearch(SearchExpression.newBuilder().setTerm(SearchTerm.newBuilder()
                                    .setAttrName(MetadataConstants.TRAC_JOB_TEMPLATE_ATTR)
                                    .setAttrType(BasicType.STRING)
                                    .setOperator(SearchOperator.EQ)
                                    .setSearchValue(MetadataCodec.encodeValue(templateId)))))
                    .build())
                    .getSearchResultList());
        }

        return results;
    }

    private static void expectErrorParts(Status.Code expectedCode, Executable call, String... expectedParts) {

        var e = Assertions.assertThrows(StatusRuntimeException.class, call);
        Assertions.assertEquals(expectedCode, e.getStatus().getCode(), String.valueOf(e.getStatus().getDescription()));

        var trailers = e.getTrailers();
        var errorDetails = trailers != null ? trailers.get(TRAC_ERROR_DETAILS_KEY) : null;

        var errorMessages = errorDetails != null
                ? errorDetails.getItemsList().stream().map(TracErrorItem::getDetail).collect(Collectors.toList())
                : new ArrayList<String>();

        Assertions.assertTrue(
                errorMessages.stream().anyMatch(msg -> Arrays.stream(expectedParts).allMatch(msg::contains)),
                "Expected an error with " + Arrays.toString(expectedParts) + ", got " + errorMessages);
    }

    private static void expectError(Status.Code expectedCode, String expectedMessage, Executable call) {

        var e = Assertions.assertThrows(StatusRuntimeException.class, call);
        Assertions.assertEquals(expectedCode, e.getStatus().getCode(), String.valueOf(e.getStatus().getDescription()));

        var trailers = e.getTrailers();
        var errorDetails = trailers != null ? trailers.get(TRAC_ERROR_DETAILS_KEY) : null;

        var errorMessages = errorDetails != null
                ? errorDetails.getItemsList().stream().map(TracErrorItem::getDetail).collect(Collectors.toList())
                : new ArrayList<String>();

        errorMessages.add(e.getStatus().getDescription());

        Assertions.assertTrue(
                errorMessages.stream().anyMatch(msg -> msg != null && msg.contains(expectedMessage)),
                "Expected error [" + expectedMessage + "], got " + errorMessages);
    }

    private static org.finos.tracdap.metadata.Tag readLatest(TagHeader objectId) {
        return readObject(MetadataUtil.selectorForLatest(objectId));
    }

    private static org.finos.tracdap.metadata.Tag readObject(TagSelector selector) {

        return platform.metaClientBlocking().readObject(MetadataReadRequest.newBuilder()
                .setTenant(TEST_TENANT)
                .setSelector(selector)
                .build());
    }

    private static FieldSchema.Builder field(String fieldName, BasicType fieldType, int fieldOrder) {

        return FieldSchema.newBuilder()
                .setFieldName(fieldName)
                .setFieldType(fieldType)
                .setFieldOrder(fieldOrder);
    }
}
