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
import org.finos.tracdap.common.validation.Validator;
import org.finos.tracdap.metadata.*;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.util.stream.Collectors;


public class DetailsRequiredTest {

    private static final Validator validator = new Validator();

    @Test
    void jobTypeWithoutDetails() {

        var job = JobDefinition.newBuilder()
                .setJobType(JobType.EXPORT_DATA)
                .build();

        expectRequired(() -> validator.validateFixedObject(job));
    }

    @Test
    void submitJobWithoutDetails() {

        var request = JobRequest.newBuilder()
                .setTenant("ACME_CORP")
                .setJob(JobDefinition.newBuilder().setJobType(JobType.EXPORT_DATA))
                .build();

        var submitJob = OrchestratorServiceProto.getDescriptor()
                .findServiceByName("TracOrchestratorApi")
                .findMethodByName("submitJob");

        expectRequired(() -> validator.validateFixedMethod(request, submitJob));
    }

    @Test
    void objectTypeWithoutDefinition() {

        var definition = ObjectDefinition.newBuilder()
                .setObjectType(ObjectType.CUSTOM)
                .build();

        expectRequired(() -> validator.validateFixedObject(definition));
    }

    private static void expectRequired(Executable validation) {

        var error = Assertions.assertThrows(EInputValidation.class, validation);

        var details = error.getDetails().getItemsList().stream()
                .map(TracErrorItem::getDetail)
                .collect(Collectors.toList());

        Assertions.assertTrue(details.stream().anyMatch(d -> d.startsWith("A value is required for [")),
                String.format("Expected a required value error, got %s", details));
    }
}
