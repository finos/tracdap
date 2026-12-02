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
import org.finos.tracdap.common.exception.EValidation;
import org.finos.tracdap.common.metadata.MetadataBundle;
import org.finos.tracdap.common.metadata.MetadataUtil;
import org.finos.tracdap.common.metadata.ResourceBundle;
import org.finos.tracdap.common.validation.Validator;
import org.finos.tracdap.metadata.*;
import org.finos.tracdap.test.flows.FlowScenario;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.*;
import java.util.stream.Collectors;


/**
 * Template validation kept in step with job validation, for every scenario in the flow scenario catalogue.
 *
 * <p>A template that fixes everything validates at save exactly as validateJob does on the same job.
 * A template with each input, parameter and (in a declared flow) model made an argument validates at save whenever
 * the job is valid, and launched with the scenario's values builds the same job.</p>
 */
class JobTemplateScenarioTest {

    private static final Path TRAC_REPO_DIR = FlowScenario.findTracRepoDir();

    private final Validator validator = new Validator();

    static List<String> scenarios() {
        return FlowScenario.scenarioNames(TRAC_REPO_DIR);
    }

    @ParameterizedTest
    @MethodSource("scenarios")
    void scenario(String scenarioName) {

        var scenario = FlowScenario.load(TRAC_REPO_DIR, scenarioName);

        // A flow that fails its own validation cannot be saved, so no template can refer to it
        if (!passes(() -> validator.validateFixedObject(scenario.flow())))
            return;

        var job = new FlowScenarioTest.ScenarioJob(scenario);
        var jobDef = job.definition(false);

        var jobResult = result(() -> validator.validateConsistency(jobDef, job.metadata, ResourceBundle.empty()));

        // Everything fixed

        var fixed = JobTemplateDefinition.newBuilder().setJob(jobDef).build();
        validator.validateFixedObject(templateObject(fixed));

        var fixedResult = result(() -> validator.validateConsistency(fixed, job.metadata, ResourceBundle.empty()));

        Assertions.assertEquals(jobResult.ok, fixedResult.ok, String.format(
                "Scenario [%s]: a template fixing everything must validate as the job does, job %s, template %s",
                scenarioName, jobResult, fixedResult));

        // Everything an argument

        var declared = scenario.flow().getParametersCount() > 0 && scenario.flow().getNodesMap().entrySet().stream()
                .filter(node -> node.getValue().getNodeType() == FlowNodeType.INPUT_NODE)
                .allMatch(node -> scenario.flow().containsInputs(node.getKey()));

        var arguments = argumentTemplate(jobDef, declared);
        validator.validateFixedObject(templateObject(arguments));

        var argumentsResult = result(() -> validator.validateConsistency(arguments, job.metadata, ResourceBundle.empty()));

        if (jobResult.ok)
            Assertions.assertTrue(argumentsResult.ok, String.format(
                    "Scenario [%s]: a template of a valid job must validate with its values as arguments, got %s",
                    scenarioName, argumentsResult));

        if (!argumentsResult.ok)
            return;

        // Launched with the scenario's values

        var templateId = TagHeader.newBuilder()
                .setObjectType(ObjectType.JOB_TEMPLATE)
                .setObjectId(UUID.randomUUID().toString())
                .setObjectVersion(1)
                .setTagVersion(1)
                .build();

        var launchMetadata = MetadataBundle.empty();
        launchMetadata.addToBundle(Map.of(), Map.of(MetadataUtil.objectKey(templateId), templateObject(arguments)), Map.of());

        var runFlow = jobDef.getRunFlow();
        var launch = JobLaunchRequest.newBuilder()
                .setTenant("ACME_CORP")
                .setTemplate(MetadataUtil.selectorFor(templateId))
                .setJobType(JobType.RUN_FLOW)
                .putAllParameters(runFlow.getParametersMap())
                .putAllInputs(runFlow.getInputsMap());

        if (declared)
            launch.putAllModels(runFlow.getModelsMap());

        validator.validateConsistency(launch.build(), launchMetadata, ResourceBundle.empty());

        var built = buildRunFlow(arguments, launch.build());
        Assertions.assertEquals(jobDef, built, String.format("Scenario [%s]: the launched job must be the scenario's job", scenarioName));

        var launchResult = result(() -> validator.validateConsistency(built, job.metadata, ResourceBundle.empty()));
        Assertions.assertEquals(jobResult.ok, launchResult.ok, String.format("Scenario [%s]: launch result", scenarioName));
    }

    static JobTemplateDefinition argumentTemplate(JobDefinition jobDef, boolean withModels) {

        var runFlow = jobDef.getRunFlow().toBuilder();
        var template = JobTemplateDefinition.newBuilder();

        for (var param : runFlow.getParametersMap().keySet())
            template.putParameters(param, JobTemplateParameter.newBuilder().setTarget(param).build());

        for (var input : runFlow.getInputsMap().keySet())
            template.putInputs(input, JobTemplateInput.newBuilder().setTarget(input).build());

        runFlow.clearParameters().clearInputs();

        if (withModels) {

            for (var model : runFlow.getModelsMap().keySet())
                template.putModels(model, JobTemplateModel.newBuilder().setTarget(model).build());

            runFlow.clearModels();
        }

        return template.setJob(jobDef.toBuilder().setRunFlow(runFlow)).build();
    }

    static JobDefinition buildRunFlow(JobTemplateDefinition template, JobLaunchRequest launch) {

        var runFlow = template.getJob().getRunFlow().toBuilder();

        template.getParametersMap().forEach((name, arg) -> runFlow.putParameters(arg.getTarget(), launch.getParametersOrThrow(name)));
        template.getInputsMap().forEach((name, arg) -> runFlow.putInputs(arg.getTarget(), launch.getInputsOrThrow(name)));
        template.getModelsMap().forEach((name, arg) -> runFlow.putModels(arg.getTarget(), launch.getModelsOrThrow(name)));

        return template.getJob().toBuilder().setRunFlow(runFlow).build();
    }

    static ObjectDefinition templateObject(JobTemplateDefinition template) {

        return ObjectDefinition.newBuilder()
                .setObjectType(ObjectType.JOB_TEMPLATE)
                .setJobTemplate(template)
                .build();
    }

    private static boolean passes(Runnable validation) {
        return result(validation).ok;
    }

    private static Result result(Runnable validation) {

        try {
            validation.run();
            return new Result(true, List.of());
        }
        catch (EValidation e) {
            var details = e.getDetails().getItemsList().stream().map(TracErrorItem::getDetail).collect(Collectors.toList());
            return new Result(false, details);
        }
    }

    private static class Result {

        final boolean ok;
        final List<String> errors;

        Result(boolean ok, List<String> errors) {
            this.ok = ok;
            this.errors = errors;
        }

        @Override
        public String toString() {
            return ok ? "valid" : "invalid " + errors;
        }
    }
}
