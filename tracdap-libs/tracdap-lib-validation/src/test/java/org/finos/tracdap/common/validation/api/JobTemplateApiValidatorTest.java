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
package org.finos.tracdap.common.validation.api;

import org.finos.tracdap.api.*;
import org.finos.tracdap.common.exception.EInputValidation;
import org.finos.tracdap.common.metadata.MetadataCodec;
import org.finos.tracdap.common.validation.Validator;
import org.finos.tracdap.metadata.*;

import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.UUID;
import java.util.stream.Collectors;


class JobTemplateApiValidatorTest {

    private static final Validator validator = new Validator();

    private static final Descriptors.ServiceDescriptor ORCHESTRATOR = OrchestratorServiceProto.getDescriptor()
            .findServiceByName("TracOrchestratorApi");

    private static TagSelector selector(ObjectType objectType) {
        return TagSelector.newBuilder().setObjectType(objectType).setObjectId(UUID.randomUUID().toString())
                .setObjectVersion(2).setLatestTag(true).build();
    }

    private static JobLaunchRequest.Builder launch() {

        return JobLaunchRequest.newBuilder()
                .setTenant("ACME_CORP")
                .setTemplate(selector(ObjectType.JOB_TEMPLATE))
                .setJobType(JobType.RUN_FLOW)
                .putParameters("reporting_date", MetadataCodec.encodeValue("2026-11-30"))
                .putInputs("portfolio", selector(ObjectType.DATA))
                .putModels("scorecard", selector(ObjectType.MODEL))
                .putPaths("report", "outbound/report.csv");
    }

    private static MetadataWriteRequest.Builder createTemplate() {

        var job = JobDefinition.newBuilder()
                .setJobType(JobType.RUN_MODEL)
                .setRunModel(RunModelJob.newBuilder().setModel(selector(ObjectType.MODEL)));

        return MetadataWriteRequest.newBuilder()
                .setTenant("ACME_CORP")
                .setObjectType(ObjectType.JOB_TEMPLATE)
                .setDefinition(ObjectDefinition.newBuilder()
                        .setObjectType(ObjectType.JOB_TEMPLATE)
                        .setJobTemplate(JobTemplateDefinition.newBuilder().setJob(job)));
    }

    private static void expectValid(Message request, String method) {
        Assertions.assertDoesNotThrow(() -> validator.validateFixedMethod(request, ORCHESTRATOR.findMethodByName(method)));
    }

    private static void expectError(Message request, String method, String expected) {

        var error = Assertions.assertThrows(EInputValidation.class,
                () -> validator.validateFixedMethod(request, ORCHESTRATOR.findMethodByName(method)));

        var details = error.getDetails().getItemsList().stream().map(TracErrorItem::getDetail).collect(Collectors.toList());

        Assertions.assertTrue(details.stream().anyMatch(d -> d.contains(expected)),
                String.format("Expected an error containing [%s], got %s", expected, details));
    }

    @Test
    void launch_valid() {

        expectValid(launch().build(), "launchJob");
        expectValid(launch().build(), "validateLaunch");
    }

    @Test
    void launch_templateAtExplicitVersion() {

        for (var method : new String[] {"launchJob", "validateLaunch"}) {

            var latest = launch().setTemplate(selector(ObjectType.JOB_TEMPLATE).toBuilder().setLatestObject(true)).build();
            expectError(latest, method, "explicit");

            var wrongType = launch().setTemplate(selector(ObjectType.FLOW)).build();
            expectError(wrongType, method, "Wrong object type");

            var fixedTag = launch().setTemplate(selector(ObjectType.JOB_TEMPLATE).toBuilder().setTagVersion(1)).build();
            expectError(fixedTag, method, "must refer to the latest tag version");
        }
    }

    @Test
    void launch_jobTypeRequired() {

        expectError(launch().clearJobType().build(), "launchJob", "jobType");
        expectError(launch().clearJobType().build(), "validateLaunch", "jobType");
    }

    @Test
    void launch_inputAndModelValuesAtExplicitVersion() {

        var latestInput = launch().putInputs("portfolio", selector(ObjectType.DATA).toBuilder().setLatestObject(true).build()).build();
        expectError(latestInput, "launchJob", "explicit");

        var asOfInput = launch().putInputs("portfolio", selector(ObjectType.DATA).toBuilder()
                .setObjectAsOf(DatetimeValue.newBuilder().setIsoDatetime("2026-11-30T00:00:00Z")).build()).build();
        expectError(asOfInput, "launchJob", "explicit");

        var latestModel = launch().putModels("scorecard", selector(ObjectType.MODEL).toBuilder().setLatestObject(true).build()).build();
        expectError(latestModel, "validateLaunch", "explicit");

        var wrongModelType = launch().putModels("scorecard", selector(ObjectType.DATA)).build();
        expectError(wrongModelType, "launchJob", "Wrong object type");
    }

    @Test
    void launch_pathsRelative() {

        var absolute = launch().putPaths("report", "/etc/report.csv").build();
        expectError(absolute, "launchJob", "report");
    }

    @Test
    void launch_reservedJobAttrsRefused() {

        var request = launch().addJobAttrs(TagUpdate.newBuilder()
                .setAttrName("trac_job_template")
                .setValue(MetadataCodec.encodeValue("x"))).build();

        expectError(request, "launchJob", "trac_job_template");
    }

    @Test
    void saveTemplate_objectType() {

        expectValid(createTemplate().build(), "createJobTemplate");

        var flowType = createTemplate().setObjectType(ObjectType.FLOW).build();
        expectError(flowType, "createJobTemplate", "JOB_TEMPLATE");

        var update = createTemplate().setPriorVersion(selector(ObjectType.JOB_TEMPLATE)).build();
        expectValid(update, "updateJobTemplate");

        var updateNoPrior = createTemplate().build();
        expectError(updateNoPrior, "updateJobTemplate", "priorVersion");
    }

    @Test
    void saveTemplate_reservedAttrsRefused() {

        var request = createTemplate().addTagUpdates(TagUpdate.newBuilder()
                .setAttrName("trac_template_job_type")
                .setValue(MetadataCodec.encodeValue("RUN_FLOW"))).build();

        expectError(request, "createJobTemplate", "trac_template_job_type");
    }

    @Test
    void saveTemplate_definitionValidated() {

        var request = createTemplate();
        request.getDefinitionBuilder().getJobTemplateBuilder().getJobBuilder().setResultId(selector(ObjectType.RESULT));

        expectError(request.build(), "createJobTemplate", "resultId");
    }
}
