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
package org.finos.tracdap.gateway.proxy.rest;

import org.finos.tracdap.api.JobLaunchRequest;
import org.finos.tracdap.api.MetadataWriteRequest;
import org.finos.tracdap.api.OrchestratorServiceProto;
import org.finos.tracdap.common.metadata.MetadataCodec;
import org.finos.tracdap.metadata.*;

import com.google.protobuf.util.JsonFormat;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;


/**
 * The REST mappings of the job template methods: each route reaches its method, with the tenant from the path.
 */
public class RestOrchestratorApiTest {

    private static final List<RestApiMethod> ORCHESTRATOR_METHODS = RestApiMethodBuilder.buildService(
            OrchestratorServiceProto.getDescriptor().findServiceByName("TracOrchestratorApi"),
            "/trac-orch/api/v1", RestOrchestratorApiTest.class.getClassLoader());

    @ParameterizedTest
    @CsvSource({
            "create-job-template, createJobTemplate",
            "update-job-template, updateJobTemplate",
            "validate-launch, validateLaunch",
            "launch-job, launchJob"})
    void jobTemplateMethods(String path, String expectedMethod) throws Exception {

        var request = new RestApiRequest("POST", URI.create("/trac-orch/api/v1/ACME_CORP/" + path));

        var method = ORCHESTRATOR_METHODS.stream()
                .filter(m -> m.requestMatcher.matches(request))
                .findFirst()
                .orElseThrow();

        Assertions.assertEquals(expectedMethod, method.methodDescriptor.getName());

        var isLaunch = expectedMethod.equals("launchJob") || expectedMethod.equals("validateLaunch");
        var body = isLaunch ? launchBody() : templateBody();
        var bodyJson = JsonFormat.printer().print(body).getBytes(StandardCharsets.UTF_8);

        var translated = method.requestTranslator.translateRequest(request, Unpooled.wrappedBuffer(bodyJson));
        var expected = isLaunch
                ? ((JobLaunchRequest) body).toBuilder().setTenant("ACME_CORP").build()
                : ((MetadataWriteRequest) body).toBuilder().setTenant("ACME_CORP").build();

        Assertions.assertEquals(expected, translated);
    }

    private static JobLaunchRequest launchBody() {

        return JobLaunchRequest.newBuilder()
                .setTemplate(selector(ObjectType.JOB_TEMPLATE))
                .setJobType(JobType.RUN_FLOW)
                .putParameters("reporting_date", MetadataCodec.encodeValue("2026-11-30"))
                .putInputs("portfolio", selector(ObjectType.DATA))
                .putModels("scorecard", selector(ObjectType.MODEL))
                .putPaths("report", "reports/2026-11.csv")
                .build();
    }

    private static MetadataWriteRequest templateBody() {

        var template = JobTemplateDefinition.newBuilder()
                .setJob(JobDefinition.newBuilder()
                        .setJobType(JobType.RUN_MODEL)
                        .setRunModel(RunModelJob.newBuilder().setModel(selector(ObjectType.MODEL))))
                .putInputs("portfolio", JobTemplateInput.newBuilder().setTarget("accounts").build());

        return MetadataWriteRequest.newBuilder()
                .setObjectType(ObjectType.JOB_TEMPLATE)
                .setDefinition(ObjectDefinition.newBuilder().setObjectType(ObjectType.JOB_TEMPLATE).setJobTemplate(template))
                .build();
    }

    private static TagSelector selector(ObjectType objectType) {

        return TagSelector.newBuilder()
                .setObjectType(objectType)
                .setObjectId(UUID.randomUUID().toString())
                .setObjectVersion(1)
                .setLatestTag(true)
                .build();
    }
}
