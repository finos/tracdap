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

import org.finos.tracdap.common.graph.GraphBuilder;
import org.finos.tracdap.common.graph.GraphSection;
import org.finos.tracdap.common.graph.Node;
import org.finos.tracdap.common.graph.NodeMetadata;
import org.finos.tracdap.common.graph.NodeNamespace;
import org.finos.tracdap.common.validation.core.ValidationContext;
import org.finos.tracdap.common.validation.core.ValidationType;
import org.finos.tracdap.common.validation.core.Validator;
import org.finos.tracdap.metadata.*;

import com.google.protobuf.Descriptors;

import java.util.*;
import java.util.stream.Collectors;

import static org.finos.tracdap.common.validation.core.ValidatorUtils.field;


/**
 * Consistency validation for job templates.
 *
 * <p>A template is checked as its job would be, with each argument's target treated as supplied.
 * Fixed values get the same checks as in a job. An argument must target a parameter, input or model node that exists,
 * its default value, restricted object and optional flag are checked against the target, and the argument's own value
 * is checked when a job is launched. Checks that depend on a model argument (a model downstream of it, or an output it
 * produces) also wait for launch.</p>
 *
 * <p>The metadata bundle holds the objects the template refers to, and the latest version of each restricted object,
 * keyed by a latest selector for each type it may have.</p>
 */
@Validator(type = ValidationType.CONSISTENCY)
public class JobTemplateConsistencyValidator {

    private static final List<ObjectType> INPUT_TYPES = List.of(ObjectType.DATA, ObjectType.FILE);

    private static final Descriptors.Descriptor JOB_TEMPLATE;
    private static final Descriptors.FieldDescriptor JT_JOB;
    private static final Descriptors.FieldDescriptor JT_PARAMETERS;
    private static final Descriptors.FieldDescriptor JT_INPUTS;
    private static final Descriptors.FieldDescriptor JT_MODELS;

    private static final Descriptors.Descriptor JOB_DEFINITION;
    private static final Descriptors.FieldDescriptor JD_RUN_MODEL;
    private static final Descriptors.FieldDescriptor JD_RUN_FLOW;
    private static final Descriptors.FieldDescriptor JD_IMPORT_DATA;
    private static final Descriptors.FieldDescriptor JD_EXPORT_DATA;

    private static final Descriptors.Descriptor RUN_MODEL_JOB;
    private static final Descriptors.FieldDescriptor RMJ_MODEL;
    private static final Descriptors.FieldDescriptor RMJ_PARAMETERS;
    private static final Descriptors.FieldDescriptor RMJ_INPUTS;
    private static final Descriptors.FieldDescriptor RMJ_RESOURCES;
    private static final Descriptors.FieldDescriptor RMJ_PER_OUTPUT_ATTRS;

    private static final Descriptors.Descriptor RUN_FLOW_JOB;
    private static final Descriptors.FieldDescriptor RFJ_FLOW;
    private static final Descriptors.FieldDescriptor RFJ_MODELS;
    private static final Descriptors.FieldDescriptor RFJ_PARAMETERS;
    private static final Descriptors.FieldDescriptor RFJ_INPUTS;
    private static final Descriptors.FieldDescriptor RFJ_OUTPUTS;
    private static final Descriptors.FieldDescriptor RFJ_RESOURCES;
    private static final Descriptors.FieldDescriptor RFJ_PER_OUTPUT_ATTRS;

    private static final Descriptors.Descriptor IMPORT_DATA_JOB;
    private static final Descriptors.FieldDescriptor IDJ_CAPTURES;

    private static final Descriptors.Descriptor EXPORT_DATA_JOB;
    private static final Descriptors.FieldDescriptor EDJ_PLACEMENTS;

    static {

        JOB_TEMPLATE = JobTemplateDefinition.getDescriptor();
        JT_JOB = field(JOB_TEMPLATE, JobTemplateDefinition.JOB_FIELD_NUMBER);
        JT_PARAMETERS = field(JOB_TEMPLATE, JobTemplateDefinition.PARAMETERS_FIELD_NUMBER);
        JT_INPUTS = field(JOB_TEMPLATE, JobTemplateDefinition.INPUTS_FIELD_NUMBER);
        JT_MODELS = field(JOB_TEMPLATE, JobTemplateDefinition.MODELS_FIELD_NUMBER);

        JOB_DEFINITION = JobDefinition.getDescriptor();
        JD_RUN_MODEL = field(JOB_DEFINITION, JobDefinition.RUNMODEL_FIELD_NUMBER);
        JD_RUN_FLOW = field(JOB_DEFINITION, JobDefinition.RUNFLOW_FIELD_NUMBER);
        JD_IMPORT_DATA = field(JOB_DEFINITION, JobDefinition.IMPORTDATA_FIELD_NUMBER);
        JD_EXPORT_DATA = field(JOB_DEFINITION, JobDefinition.EXPORTDATA_FIELD_NUMBER);

        RUN_MODEL_JOB = RunModelJob.getDescriptor();
        RMJ_MODEL = field(RUN_MODEL_JOB, RunModelJob.MODEL_FIELD_NUMBER);
        RMJ_PARAMETERS = field(RUN_MODEL_JOB, RunModelJob.PARAMETERS_FIELD_NUMBER);
        RMJ_INPUTS = field(RUN_MODEL_JOB, RunModelJob.INPUTS_FIELD_NUMBER);
        RMJ_RESOURCES = field(RUN_MODEL_JOB, RunModelJob.RESOURCES_FIELD_NUMBER);
        RMJ_PER_OUTPUT_ATTRS = field(RUN_MODEL_JOB, RunModelJob.PEROUTPUTATTRS_FIELD_NUMBER);

        RUN_FLOW_JOB = RunFlowJob.getDescriptor();
        RFJ_FLOW = field(RUN_FLOW_JOB, RunFlowJob.FLOW_FIELD_NUMBER);
        RFJ_MODELS = field(RUN_FLOW_JOB, RunFlowJob.MODELS_FIELD_NUMBER);
        RFJ_PARAMETERS = field(RUN_FLOW_JOB, RunFlowJob.PARAMETERS_FIELD_NUMBER);
        RFJ_INPUTS = field(RUN_FLOW_JOB, RunFlowJob.INPUTS_FIELD_NUMBER);
        RFJ_OUTPUTS = field(RUN_FLOW_JOB, RunFlowJob.OUTPUTS_FIELD_NUMBER);
        RFJ_RESOURCES = field(RUN_FLOW_JOB, RunFlowJob.RESOURCES_FIELD_NUMBER);
        RFJ_PER_OUTPUT_ATTRS = field(RUN_FLOW_JOB, RunFlowJob.PEROUTPUTATTRS_FIELD_NUMBER);

        IMPORT_DATA_JOB = ImportDataJob.getDescriptor();
        IDJ_CAPTURES = field(IMPORT_DATA_JOB, ImportDataJob.CAPTURES_FIELD_NUMBER);

        EXPORT_DATA_JOB = ExportDataJob.getDescriptor();
        EDJ_PLACEMENTS = field(EXPORT_DATA_JOB, ExportDataJob.PLACEMENTS_FIELD_NUMBER);
    }

    @Validator
    public static ValidationContext jobTemplate(JobTemplateDefinition template, ValidationContext ctx) {

        switch (template.getJob().getJobType()) {

            case RUN_FLOW: return runFlowTemplate(template, ctx);
            case RUN_MODEL: return runModelTemplate(template, ctx);
            case IMPORT_DATA: return importDataTemplate(template, ctx);
            case EXPORT_DATA: return exportDataTemplate(template, ctx);

            default:
                return ctx;
        }
    }

    /**
     * The latest selectors under which the orchestrator loads a restricted object, one for each type it may have.
     */
    public static List<TagSelector> restrictedObjectSelectors(String objectId, List<ObjectType> objectTypes) {

        return objectTypes.stream()
                .map(objectType -> TagSelector.newBuilder()
                        .setObjectType(objectType)
                        .setObjectId(objectId)
                        .setLatestObject(true)
                        .setLatestTag(true)
                        .build())
                .collect(Collectors.toList());
    }

    public static List<ObjectType> inputTypes() {
        return INPUT_TYPES;
    }


    // -----------------------------------------------------------------------------------------------------------------
    //   Run flow
    // -----------------------------------------------------------------------------------------------------------------


    @SuppressWarnings("unchecked")
    private static ValidationContext runFlowTemplate(JobTemplateDefinition template, ValidationContext ctx) {

        var job = template.getJob().getRunFlow();

        ctx = ctx.push(JT_JOB).push(JD_RUN_FLOW).push(RFJ_FLOW)
                .apply(JobConsistencyValidator::flowAvailable, TagSelector.class)
                .pop().pop().pop();

        if (ctx.failed())
            return ctx;

        var flow = ctx.getMetadataBundle().getObject(job.getFlow()).getFlow();

        if (template.getModelsCount() > 0 && !declaresInputs(flow)) {

            ctx = ctx.pushMap(JT_MODELS, JobTemplateDefinition::getModelsMap);

            for (var arg : new TreeMap<>(template.getModelsMap()).entrySet()) {
                ctx = ctx.pushMapKey(arg.getKey())
                        .error(String.format(
                                "Model node [%s] can be an argument only in a flow that declares its inputs",
                                arg.getValue().getTarget()))
                        .pop();
            }

            return ctx.pop();
        }

        // Parameter defaults stand in for their arguments, so a default is checked as the value it would be at launch

        var probe = job.toBuilder();
        template.getParametersMap().values().stream().filter(JobTemplateParameter::hasDefaultValue)
                .forEach(arg -> probe.putParameters(arg.getTarget(), arg.getDefaultValue()));

        var builder = new GraphBuilder(
                NodeNamespace.ROOT, ctx.getMetadataBundle(), ctx.getResourceBundle(),
                JobConsistencyValidator.graphErrorHandler(ctx));

        var graph = builder.buildRunFlowJob(probe.build());

        var modelNodes = nodesOfType(graph, FlowNodeType.MODEL_NODE);
        var paramNodes = nodesOfType(graph, FlowNodeType.PARAMETER_NODE);
        var inputNodes = nodesOfType(graph, FlowNodeType.INPUT_NODE);
        var outputNodes = nodesOfType(graph, FlowNodeType.OUTPUT_NODE);

        var openModels = modelNodes.values().stream()
                .filter(node -> node.payload().runtimeObjectType() != ObjectType.MODEL)
                .map(node -> node.nodeId().name())
                .collect(Collectors.toSet());

        var modelTargets = targets(template.getModelsMap(), JobTemplateModel::getTarget);
        var paramTargets = targets(template.getParametersMap(), JobTemplateParameter::getTarget);
        var inputTargets = targets(template.getInputsMap(), JobTemplateInput::getTarget);

        // Fixed values in the job

        ctx = ctx.push(JT_JOB).push(JD_RUN_FLOW);

        ctx = ctx.pushMap(RFJ_MODELS, RunFlowJob::getModelsMap);

        for (var model : job.getModelsMap().entrySet()) {

            var node = modelNodes.get(model.getKey());
            ctx = ctx.pushMapKey(model.getKey());

            if (node == null)
                ctx = ctx.error(String.format("Unexpected model [%s]", model.getKey()));
            else if (!dependsOn(node, openModels))
                ctx = JobConsistencyValidator.modelMatchesFlow(model.getKey(), model.getValue(), node, graph, ctx);

            ctx = ctx.pop();
        }

        ctx = missingItems("model", modelNodes, job.getModelsMap().keySet(), modelTargets.keySet(), n -> false, ctx);
        ctx = ctx.pop();

        ctx = ctx.pushMap(RFJ_PARAMETERS, RunFlowJob::getParametersMap);

        for (var param : job.getParametersMap().entrySet()) {

            var node = paramNodes.get(param.getKey());
            ctx = ctx.pushMapKey(param.getKey());

            if (node != null)
                ctx = JobConsistencyValidator.paramMatchesSchema(param.getKey(), param.getValue(), node, ctx);
            else if (flow.containsParameters(param.getKey()))
                ctx = JobConsistencyValidator.paramMatchesSchema(param.getKey(), param.getValue(), flow.getParametersOrThrow(param.getKey()), ctx);
            else
                ctx = ctx.error(String.format("Unexpected parameter [%s]", param.getKey()));

            ctx = ctx.pop();
        }

        ctx = missingItems("parameter", paramNodes, job.getParametersMap().keySet(), paramTargets.keySet(), n -> false, ctx);
        ctx = ctx.pop();

        ctx = ctx.pushMap(RFJ_INPUTS, RunFlowJob::getInputsMap);

        for (var input : job.getInputsMap().entrySet()) {

            var node = inputNodes.get(input.getKey());
            ctx = ctx.pushMapKey(input.getKey());

            if (node == null)
                ctx = ctx.error(String.format("Unexpected input [%s]", input.getKey()));
            else if (!awaitsModelArgument(node, openModels, graph))
                ctx = JobConsistencyValidator.inputMatchesSchema(input.getKey(), input.getValue(), node, ctx);

            ctx = ctx.pop();
        }

        ctx = missingItems(
                "input", inputNodes, job.getInputsMap().keySet(), inputTargets.keySet(),
                node -> JobConsistencyValidator.allowOptionalFlowInputs(node) || awaitsModelArgument(node, openModels, graph), ctx);

        ctx = ctx.pop();

        ctx = ctx.pushMap(RFJ_RESOURCES, RunFlowJob::getResourcesMap)
                .apply(JobConsistencyValidator::runFlowResources, Map.class, graph)
                .pop();

        ctx = ctx.pushMap(RFJ_OUTPUTS, RunFlowJob::getOutputsMap);

        for (var output : outputNodes.values()) {
            if (!dependsOn(output, openModels))
                ctx = JobConsistencyValidator.outputNode(output.nodeId().name(), output, graph, ctx);
        }

        ctx = ctx.pop();

        ctx = ctx.pushMap(RFJ_PER_OUTPUT_ATTRS, RunFlowJob::getPerOutputAttrsMap)
                .apply(JobConsistencyValidator::runFlowPerOutputAttrs, Map.class, graph)
                .pop();

        ctx = JobConsistencyValidator.runFlowExportStorage(job, graph, ctx);

        ctx = ctx.pop().pop();

        // Arguments

        ctx = ctx.pushMap(JT_MODELS, JobTemplateDefinition::getModelsMap);

        for (var arg : template.getModelsMap().entrySet()) {

            var target = arg.getValue().getTarget();
            var node = modelNodes.get(target);
            ctx = ctx.pushMapKey(arg.getKey());

            if (node == null) {
                ctx = noSuchTarget(arg.getKey(), "model node", target, "flow", ctx);
            }
            else if (arg.getValue().hasObjectId()) {
                ctx = restrictedObject(arg.getKey(), arg.getValue().getObjectId(), List.of(ObjectType.MODEL), ObjectType.MODEL, ctx);
            }

            ctx = ctx.pop();
        }

        ctx = ctx.pop();

        ctx = ctx.pushMap(JT_PARAMETERS, JobTemplateDefinition::getParametersMap);

        for (var arg : template.getParametersMap().entrySet()) {

            var target = arg.getValue().getTarget();
            var node = paramNodes.get(target);
            ctx = ctx.pushMapKey(arg.getKey());

            // A declared parameter used only by a model argument has no node until the model is known

            if (node == null && !flow.containsParameters(target))
                ctx = noSuchTarget(arg.getKey(), "parameter", target, "flow", ctx);
            else if (arg.getValue().hasDefaultValue() && node != null)
                ctx = JobConsistencyValidator.paramMatchesSchema(target, arg.getValue().getDefaultValue(), node, ctx);
            else if (arg.getValue().hasDefaultValue())
                ctx = JobConsistencyValidator.paramMatchesSchema(target, arg.getValue().getDefaultValue(), flow.getParametersOrThrow(target), ctx);

            ctx = ctx.pop();
        }

        ctx = ctx.pop();

        ctx = ctx.pushMap(JT_INPUTS, JobTemplateDefinition::getInputsMap);

        for (var arg : template.getInputsMap().entrySet()) {

            var target = arg.getValue().getTarget();
            var node = inputNodes.get(target);
            ctx = ctx.pushMapKey(arg.getKey());

            if (node == null) {
                ctx = noSuchTarget(arg.getKey(), "input", target, "flow", ctx);
            }
            else {

                if (arg.getValue().getOptional() && !JobConsistencyValidator.allowOptionalFlowInputs(node) && !awaitsModelArgument(node, openModels, graph))
                    ctx = optionalTargetRequired(arg.getKey(), target, ctx);

                var inputSchema = node.payload().modelInputSchema();
                var expectedType = inputSchema != null ? inputSchema.getObjectType() : null;

                if (arg.getValue().hasObjectId())
                    ctx = restrictedObject(arg.getKey(), arg.getValue().getObjectId(), INPUT_TYPES, expectedType, ctx);
            }

            ctx = ctx.pop();
        }

        return ctx.pop();
    }

    static boolean declaresInputs(FlowDefinition flow) {

        return flow.getNodesMap().entrySet().stream()
                .filter(node -> node.getValue().getNodeType() == FlowNodeType.INPUT_NODE)
                .allMatch(node -> flow.containsInputs(node.getKey()));
    }

    private static Map<String, Node<NodeMetadata>> nodesOfType(GraphSection<NodeMetadata> graph, FlowNodeType nodeType) {

        return graph.nodes().values().stream()
                .filter(node -> node.payload().flowNode().getNodeType() == nodeType)
                .collect(Collectors.toMap(node -> node.nodeId().name(), node -> node));
    }

    // An input with no schema from the flow or a fixed model takes its schema from a model argument, known at launch
    private static boolean awaitsModelArgument(Node<NodeMetadata> inputNode, Set<String> openModels, GraphSection<NodeMetadata> graph) {

        if (inputNode.payload().modelInputSchema() != null)
            return false;

        var inputName = inputNode.nodeId().name();

        return graph.nodes().values().stream()
                .filter(node -> openModels.contains(node.nodeId().name()))
                .anyMatch(node -> dependsOn(node, Set.of(inputName)));
    }

    private static boolean dependsOn(Node<NodeMetadata> node, Set<String> nodeNames) {

        return node.dependencies().values().stream()
                .anyMatch(socket -> nodeNames.contains(socket.nodeId().name()));
    }


    // -----------------------------------------------------------------------------------------------------------------
    //   Run model
    // -----------------------------------------------------------------------------------------------------------------


    @SuppressWarnings("unchecked")
    private static ValidationContext runModelTemplate(JobTemplateDefinition template, ValidationContext ctx) {

        var job = template.getJob().getRunModel();
        var modelObj = ctx.getMetadataBundle().hasObject(job.getModel())
                ? ctx.getMetadataBundle().getObject(job.getModel(), false)
                : null;

        if (modelObj == null) {

            return ctx.push(JT_JOB).push(JD_RUN_MODEL).push(RMJ_MODEL)
                    .error("Model definition is not available for [" + job.getModel().getObjectId() + "]")
                    .pop().pop().pop();
        }

        var modelDef = modelObj.getModel();
        var paramTargets = targets(template.getParametersMap(), JobTemplateParameter::getTarget);
        var inputTargets = targets(template.getInputsMap(), JobTemplateInput::getTarget);

        // Fixed values in the job

        ctx = ctx.push(JT_JOB).push(JD_RUN_MODEL);

        ctx = ctx.pushMap(RMJ_PARAMETERS, RunModelJob::getParametersMap);

        for (var param : job.getParametersMap().entrySet()) {

            var paramDef = modelDef.getParametersOrDefault(param.getKey(), null);
            ctx = ctx.pushMapKey(param.getKey());

            if (paramDef == null)
                ctx = ctx.error(String.format("Unexpected parameter [%s]", param.getKey()));
            else
                ctx = JobConsistencyValidator.paramMatchesSchema(param.getKey(), param.getValue(), paramDef, ctx);

            ctx = ctx.pop();
        }

        ctx = missingItems("parameter", modelDef.getParametersMap(), job.getParametersMap().keySet(), paramTargets.keySet(), p -> false, ctx);
        ctx = ctx.pop();

        ctx = ctx.pushMap(RMJ_INPUTS, RunModelJob::getInputsMap);

        for (var input : job.getInputsMap().entrySet()) {

            var inputDef = modelDef.getInputsOrDefault(input.getKey(), null);
            ctx = ctx.pushMapKey(input.getKey());

            if (inputDef == null)
                ctx = ctx.error(String.format("Unexpected input [%s]", input.getKey()));
            else
                ctx = JobConsistencyValidator.inputMatchesSchema(input.getKey(), input.getValue(), inputDef, ctx);

            ctx = ctx.pop();
        }

        ctx = missingItems(
                "input", modelDef.getInputsMap(), job.getInputsMap().keySet(), inputTargets.keySet(),
                JobConsistencyValidator::allowOptionalModelInputs, ctx);

        ctx = ctx.pop();

        ctx = ctx.pushMap(RMJ_RESOURCES, RunModelJob::getResourcesMap)
                .apply(JobConsistencyValidator::runModelResources, Map.class, modelDef.getResourcesMap())
                .pop();

        ctx = ctx.pushMap(RMJ_PER_OUTPUT_ATTRS, RunModelJob::getPerOutputAttrsMap)
                .apply(JobConsistencyValidator::runModelPerOutputAttrs, Map.class, modelDef.getOutputsMap())
                .pop();

        ctx = ctx.pop().pop();

        // Arguments

        ctx = ctx.pushMap(JT_PARAMETERS, JobTemplateDefinition::getParametersMap);

        for (var arg : template.getParametersMap().entrySet()) {

            var target = arg.getValue().getTarget();
            var paramDef = modelDef.getParametersOrDefault(target, null);
            ctx = ctx.pushMapKey(arg.getKey());

            if (paramDef == null)
                ctx = noSuchTarget(arg.getKey(), "parameter", target, "model", ctx);
            else if (arg.getValue().hasDefaultValue())
                ctx = JobConsistencyValidator.paramMatchesSchema(target, arg.getValue().getDefaultValue(), paramDef, ctx);

            ctx = ctx.pop();
        }

        ctx = ctx.pop();

        ctx = ctx.pushMap(JT_INPUTS, JobTemplateDefinition::getInputsMap);

        for (var arg : template.getInputsMap().entrySet()) {

            var target = arg.getValue().getTarget();
            var inputDef = modelDef.getInputsOrDefault(target, null);
            ctx = ctx.pushMapKey(arg.getKey());

            if (inputDef == null) {
                ctx = noSuchTarget(arg.getKey(), "input", target, "model", ctx);
            }
            else {

                if (arg.getValue().getOptional() && !JobConsistencyValidator.allowOptionalModelInputs(inputDef))
                    ctx = optionalTargetRequired(arg.getKey(), target, ctx);

                if (arg.getValue().hasObjectId())
                    ctx = restrictedObject(arg.getKey(), arg.getValue().getObjectId(), INPUT_TYPES, inputDef.getObjectType(), ctx);
            }

            ctx = ctx.pop();
        }

        return ctx.pop();
    }


    // -----------------------------------------------------------------------------------------------------------------
    //   Import and export
    // -----------------------------------------------------------------------------------------------------------------


    @SuppressWarnings("unchecked")
    private static ValidationContext importDataTemplate(JobTemplateDefinition template, ValidationContext ctx) {

        return ctx.push(JT_JOB).push(JD_IMPORT_DATA)
                .pushMap(IDJ_CAPTURES, ImportDataJob::getCapturesMap)
                .apply(JobConsistencyValidator::captureSources, Map.class)
                .pop().pop().pop();
    }

    @SuppressWarnings("unchecked")
    private static ValidationContext exportDataTemplate(JobTemplateDefinition template, ValidationContext ctx) {

        return ctx.push(JT_JOB).push(JD_EXPORT_DATA)
                .pushMap(EDJ_PLACEMENTS, ExportDataJob::getPlacementsMap)
                .apply(JobConsistencyValidator::placementTargets, Map.class)
                .pop().pop().pop();
    }


    // -----------------------------------------------------------------------------------------------------------------
    //   Helpers
    // -----------------------------------------------------------------------------------------------------------------


    private static <T> Map<String, String> targets(Map<String, T> arguments, java.util.function.Function<T, String> getTarget) {

        var targets = new HashMap<String, String>();

        for (var arg : arguments.entrySet())
            targets.put(getTarget.apply(arg.getValue()), arg.getKey());

        return targets;
    }

    private static <T> ValidationContext missingItems(
            String itemType, Map<String, T> required,
            Set<String> fixed, Set<String> argumentTargets,
            java.util.function.Function<T, Boolean> allowMissing,
            ValidationContext ctx) {

        for (var item : new TreeMap<>(required).entrySet()) {

            var name = item.getKey();

            if (fixed.contains(name) || argumentTargets.contains(name) || allowMissing.apply(item.getValue()))
                continue;

            ctx = ctx.error(String.format(
                    "Missing required %s [%s], it must be fixed in the job or filled by an argument",
                    itemType, name));
        }

        return ctx;
    }

    private static ValidationContext noSuchTarget(String argName, String kind, String target, String owner, ValidationContext ctx) {

        return ctx.error(String.format(
                "Argument [%s] targets %s [%s], which the %s does not have",
                argName, kind, target, owner));
    }

    private static ValidationContext optionalTargetRequired(String argName, String target, ValidationContext ctx) {

        return ctx.error(String.format(
                "Argument [%s] cannot be optional, its target input [%s] is required",
                argName, target));
    }

    private static ValidationContext restrictedObject(
            String argName, String objectId,
            List<ObjectType> possibleTypes, ObjectType expectedType,
            ValidationContext ctx) {

        ObjectDefinition restricted = null;

        for (var selector : restrictedObjectSelectors(objectId, possibleTypes)) {
            if (ctx.getMetadataBundle().hasObject(selector)) {
                restricted = ctx.getMetadataBundle().getObject(selector, false);
                break;
            }
        }

        if (restricted == null) {
            return ctx.error(String.format(
                    "The restricted object [%s] of argument [%s] is not available",
                    objectId, argName));
        }

        if (expectedType != null && restricted.getObjectType() != expectedType) {
            return ctx.error(String.format(
                    "The restricted object [%s] of argument [%s] is the wrong object type (expected %s, got %s)",
                    objectId, argName, expectedType, restricted.getObjectType()));
        }

        return ctx;
    }
}
