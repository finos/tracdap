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

import org.finos.tracdap.common.validation.core.ValidationContext;
import org.finos.tracdap.common.validation.core.ValidationFunction;
import org.finos.tracdap.common.validation.core.ValidationType;
import org.finos.tracdap.common.validation.core.Validator;
import org.finos.tracdap.metadata.*;

import com.google.protobuf.Descriptors;

import java.util.*;
import java.util.function.Function;

import static org.finos.tracdap.common.validation.core.ValidatorUtils.field;


/**
 * Static validation for job templates.
 *
 * <p>This validator checks the shape of a template: its job type, the fields its job may not hold,
 * explicit versions for every object it refers to and the structure of its arguments.
 * The fields of the job are checked by the orchestrator as for a job request, with each argument's target filled in.
 * Whether each target exists, and fits its argument, is checked by consistency validation.</p>
 */
@Validator(type = ValidationType.STATIC)
public class JobTemplateValidator {

    public static final Set<JobType> TEMPLATE_JOB_TYPES = EnumSet.of(
            JobType.RUN_MODEL,
            JobType.RUN_FLOW,
            JobType.IMPORT_DATA,
            JobType.EXPORT_DATA);

    private static final List<ObjectType> INPUT_TYPES = List.of(ObjectType.DATA, ObjectType.FILE);

    private static final Descriptors.Descriptor JOB_TEMPLATE;
    private static final Descriptors.FieldDescriptor JT_JOB;
    private static final Descriptors.FieldDescriptor JT_PARAMETERS;
    private static final Descriptors.FieldDescriptor JT_INPUTS;
    private static final Descriptors.FieldDescriptor JT_MODELS;
    private static final Descriptors.FieldDescriptor JT_PATHS;

    private static final Descriptors.Descriptor JOB_DEFINITION;
    private static final Descriptors.FieldDescriptor JD_JOB_TYPE;
    private static final Descriptors.FieldDescriptor JD_RUN_MODEL;
    private static final Descriptors.FieldDescriptor JD_RUN_FLOW;
    private static final Descriptors.FieldDescriptor JD_IMPORT_DATA;
    private static final Descriptors.FieldDescriptor JD_EXPORT_DATA;
    private static final Descriptors.FieldDescriptor JD_RESULT_ID;
    private static final Descriptors.FieldDescriptor JD_CONTEXT;
    private static final Descriptors.FieldDescriptor JD_CONTEXT_PART;
    private static final Descriptors.FieldDescriptor JD_TEMPLATE;

    private static final Descriptors.Descriptor RUN_MODEL_JOB;
    private static final Descriptors.FieldDescriptor RMJ_MODEL;
    private static final Descriptors.FieldDescriptor RMJ_INPUTS;
    private static final Descriptors.FieldDescriptor RMJ_OUTPUTS;
    private static final Descriptors.FieldDescriptor RMJ_PRIOR_OUTPUTS;

    private static final Descriptors.Descriptor RUN_FLOW_JOB;
    private static final Descriptors.FieldDescriptor RFJ_FLOW;
    private static final Descriptors.FieldDescriptor RFJ_INPUTS;
    private static final Descriptors.FieldDescriptor RFJ_MODELS;
    private static final Descriptors.FieldDescriptor RFJ_OUTPUTS;
    private static final Descriptors.FieldDescriptor RFJ_PRIOR_OUTPUTS;

    private static final Descriptors.Descriptor IMPORT_DATA_JOB;
    private static final Descriptors.FieldDescriptor IDJ_CAPTURES;

    private static final Descriptors.Descriptor CAPTURE_SOURCE;
    private static final Descriptors.FieldDescriptor CS_SCHEMA_ID;

    private static final Descriptors.Descriptor EXPORT_DATA_JOB;
    private static final Descriptors.FieldDescriptor EDJ_PLACEMENTS;

    private static final Descriptors.Descriptor PLACEMENT_TARGET;
    private static final Descriptors.FieldDescriptor PT_DATA_ID;

    private static final Descriptors.Descriptor TEMPLATE_PARAMETER;
    private static final Descriptors.FieldDescriptor TPA_TARGET;
    private static final Descriptors.FieldDescriptor TPA_DEFAULT_VALUE;

    private static final Descriptors.Descriptor TEMPLATE_INPUT;
    private static final Descriptors.FieldDescriptor TI_TARGET;
    private static final Descriptors.FieldDescriptor TI_DEFAULT_VALUE;
    private static final Descriptors.FieldDescriptor TI_OBJECT_ID;

    private static final Descriptors.Descriptor TEMPLATE_MODEL;
    private static final Descriptors.FieldDescriptor TM_TARGET;
    private static final Descriptors.FieldDescriptor TM_DEFAULT_VALUE;
    private static final Descriptors.FieldDescriptor TM_OBJECT_ID;

    private static final Descriptors.Descriptor TEMPLATE_PATH;
    private static final Descriptors.FieldDescriptor TPT_TARGET;
    private static final Descriptors.FieldDescriptor TPT_DEFAULT_VALUE;

    static {

        JOB_TEMPLATE = JobTemplateDefinition.getDescriptor();
        JT_JOB = field(JOB_TEMPLATE, JobTemplateDefinition.JOB_FIELD_NUMBER);
        JT_PARAMETERS = field(JOB_TEMPLATE, JobTemplateDefinition.PARAMETERS_FIELD_NUMBER);
        JT_INPUTS = field(JOB_TEMPLATE, JobTemplateDefinition.INPUTS_FIELD_NUMBER);
        JT_MODELS = field(JOB_TEMPLATE, JobTemplateDefinition.MODELS_FIELD_NUMBER);
        JT_PATHS = field(JOB_TEMPLATE, JobTemplateDefinition.PATHS_FIELD_NUMBER);

        JOB_DEFINITION = JobDefinition.getDescriptor();
        JD_JOB_TYPE = field(JOB_DEFINITION, JobDefinition.JOBTYPE_FIELD_NUMBER);
        JD_RUN_MODEL = field(JOB_DEFINITION, JobDefinition.RUNMODEL_FIELD_NUMBER);
        JD_RUN_FLOW = field(JOB_DEFINITION, JobDefinition.RUNFLOW_FIELD_NUMBER);
        JD_IMPORT_DATA = field(JOB_DEFINITION, JobDefinition.IMPORTDATA_FIELD_NUMBER);
        JD_EXPORT_DATA = field(JOB_DEFINITION, JobDefinition.EXPORTDATA_FIELD_NUMBER);
        JD_RESULT_ID = field(JOB_DEFINITION, JobDefinition.RESULTID_FIELD_NUMBER);
        JD_CONTEXT = field(JOB_DEFINITION, JobDefinition.CONTEXT_FIELD_NUMBER);
        JD_CONTEXT_PART = field(JOB_DEFINITION, JobDefinition.CONTEXTPART_FIELD_NUMBER);
        JD_TEMPLATE = field(JOB_DEFINITION, JobDefinition.TEMPLATE_FIELD_NUMBER);

        RUN_MODEL_JOB = RunModelJob.getDescriptor();
        RMJ_MODEL = field(RUN_MODEL_JOB, RunModelJob.MODEL_FIELD_NUMBER);
        RMJ_INPUTS = field(RUN_MODEL_JOB, RunModelJob.INPUTS_FIELD_NUMBER);
        RMJ_OUTPUTS = field(RUN_MODEL_JOB, RunModelJob.OUTPUTS_FIELD_NUMBER);
        RMJ_PRIOR_OUTPUTS = field(RUN_MODEL_JOB, RunModelJob.PRIOROUTPUTS_FIELD_NUMBER);

        RUN_FLOW_JOB = RunFlowJob.getDescriptor();
        RFJ_FLOW = field(RUN_FLOW_JOB, RunFlowJob.FLOW_FIELD_NUMBER);
        RFJ_INPUTS = field(RUN_FLOW_JOB, RunFlowJob.INPUTS_FIELD_NUMBER);
        RFJ_MODELS = field(RUN_FLOW_JOB, RunFlowJob.MODELS_FIELD_NUMBER);
        RFJ_OUTPUTS = field(RUN_FLOW_JOB, RunFlowJob.OUTPUTS_FIELD_NUMBER);
        RFJ_PRIOR_OUTPUTS = field(RUN_FLOW_JOB, RunFlowJob.PRIOROUTPUTS_FIELD_NUMBER);

        IMPORT_DATA_JOB = ImportDataJob.getDescriptor();
        IDJ_CAPTURES = field(IMPORT_DATA_JOB, ImportDataJob.CAPTURES_FIELD_NUMBER);

        CAPTURE_SOURCE = CaptureSource.getDescriptor();
        CS_SCHEMA_ID = field(CAPTURE_SOURCE, CaptureSource.SCHEMAID_FIELD_NUMBER);

        EXPORT_DATA_JOB = ExportDataJob.getDescriptor();
        EDJ_PLACEMENTS = field(EXPORT_DATA_JOB, ExportDataJob.PLACEMENTS_FIELD_NUMBER);

        PLACEMENT_TARGET = PlacementTarget.getDescriptor();
        PT_DATA_ID = field(PLACEMENT_TARGET, PlacementTarget.DATAID_FIELD_NUMBER);

        TEMPLATE_PARAMETER = JobTemplateParameter.getDescriptor();
        TPA_TARGET = field(TEMPLATE_PARAMETER, JobTemplateParameter.TARGET_FIELD_NUMBER);
        TPA_DEFAULT_VALUE = field(TEMPLATE_PARAMETER, JobTemplateParameter.DEFAULTVALUE_FIELD_NUMBER);

        TEMPLATE_INPUT = JobTemplateInput.getDescriptor();
        TI_TARGET = field(TEMPLATE_INPUT, JobTemplateInput.TARGET_FIELD_NUMBER);
        TI_DEFAULT_VALUE = field(TEMPLATE_INPUT, JobTemplateInput.DEFAULTVALUE_FIELD_NUMBER);
        TI_OBJECT_ID = field(TEMPLATE_INPUT, JobTemplateInput.OBJECTID_FIELD_NUMBER);

        TEMPLATE_MODEL = JobTemplateModel.getDescriptor();
        TM_TARGET = field(TEMPLATE_MODEL, JobTemplateModel.TARGET_FIELD_NUMBER);
        TM_DEFAULT_VALUE = field(TEMPLATE_MODEL, JobTemplateModel.DEFAULTVALUE_FIELD_NUMBER);
        TM_OBJECT_ID = field(TEMPLATE_MODEL, JobTemplateModel.OBJECTID_FIELD_NUMBER);

        TEMPLATE_PATH = JobTemplatePath.getDescriptor();
        TPT_TARGET = field(TEMPLATE_PATH, JobTemplatePath.TARGET_FIELD_NUMBER);
        TPT_DEFAULT_VALUE = field(TEMPLATE_PATH, JobTemplatePath.DEFAULTVALUE_FIELD_NUMBER);
    }

    @Validator
    public static ValidationContext jobTemplate(JobTemplateDefinition msg, ValidationContext ctx) {

        ctx = ctx.push(JT_JOB)
                .apply(CommonValidators::required)
                .apply(JobTemplateValidator::templateJob, JobDefinition.class)
                .pop();

        if (ctx.failed())
            return ctx;

        var job = msg.getJob();
        var jobType = job.getJobType();
        var isRunJob = jobType == JobType.RUN_MODEL || jobType == JobType.RUN_FLOW;

        ctx = ctx.pushMap(JT_PARAMETERS)
                .apply(argumentKindAllowed(isRunJob, "parameter", jobType))
                .applyMapKeys(JobTemplateValidator::argumentName)
                .applyMapValues((arg, c) -> parameterArgument(arg, job, c), JobTemplateParameter.class)
                .pop();

        ctx = ctx.pushMap(JT_INPUTS)
                .apply(argumentKindAllowed(isRunJob, "input", jobType))
                .applyMapKeys(JobTemplateValidator::argumentName)
                .applyMapValues((arg, c) -> inputArgument(arg, job, c), JobTemplateInput.class)
                .pop();

        ctx = ctx.pushMap(JT_MODELS)
                .apply(argumentKindAllowed(jobType == JobType.RUN_FLOW, "model", jobType))
                .applyMapKeys(JobTemplateValidator::argumentName)
                .applyMapValues((arg, c) -> modelArgument(arg, job, c), JobTemplateModel.class)
                .pop();

        ctx = ctx.pushMap(JT_PATHS)
                .apply(argumentKindAllowed(!isRunJob, "path", jobType))
                .applyMapKeys(JobTemplateValidator::argumentName)
                .applyMapValues((arg, c) -> pathArgument(arg, job, c), JobTemplatePath.class)
                .pop();

        ctx = uniqueArgumentNames(msg, ctx);
        ctx = uniqueTargets(JT_PARAMETERS, JobTemplateDefinition::getParametersMap, msg.getParametersMap(), JobTemplateParameter::getTarget, ctx);
        ctx = uniqueTargets(JT_INPUTS, JobTemplateDefinition::getInputsMap, msg.getInputsMap(), JobTemplateInput::getTarget, ctx);
        ctx = uniqueTargets(JT_MODELS, JobTemplateDefinition::getModelsMap, msg.getModelsMap(), JobTemplateModel::getTarget, ctx);
        ctx = uniqueTargets(JT_PATHS, JobTemplateDefinition::getPathsMap, msg.getPathsMap(), JobTemplatePath::getTarget, ctx);

        return ctx;
    }

    private static ValidationContext templateJob(JobDefinition job, ValidationContext ctx) {

        ctx = ctx.push(JD_JOB_TYPE)
                .apply(CommonValidators::required)
                .apply(JobTemplateValidator::templateJobType, JobType.class)
                .pop();

        if (ctx.failed())
            return ctx;

        ctx = ctx.push(JD_RESULT_ID)
                .apply(CommonValidators::omitted)
                .pop();

        ctx = ctx.push(JD_TEMPLATE)
                .apply(CommonValidators::omitted)
                .pop();

        ctx = ctx.push(JD_CONTEXT)
                .apply(CommonValidators::optional)
                .apply(ObjectIdValidator::tagSelector, TagSelector.class)
                .apply(ObjectIdValidator::selectorType, TagSelector.class, ObjectType.CUSTOM)
                .apply(ObjectIdValidator::explicitObjectVersion, TagSelector.class)
                .pop();

        ctx = ctx.push(JD_CONTEXT_PART)
                .apply(CommonValidators.onlyIf(job.hasContext(), "a context is given"))
                .pop();

        switch (job.getJobType()) {

            case RUN_MODEL:
                return ctx.push(JD_RUN_MODEL)
                        .apply(CommonValidators::required)
                        .apply(JobTemplateValidator::templateRunModel, RunModelJob.class)
                        .pop();

            case RUN_FLOW:
                return ctx.push(JD_RUN_FLOW)
                        .apply(CommonValidators::required)
                        .apply(JobTemplateValidator::templateRunFlow, RunFlowJob.class)
                        .pop();

            case IMPORT_DATA:
                return ctx.push(JD_IMPORT_DATA)
                        .apply(CommonValidators::required)
                        .apply(JobTemplateValidator::templateImportData, ImportDataJob.class)
                        .pop();

            case EXPORT_DATA:
                return ctx.push(JD_EXPORT_DATA)
                        .apply(CommonValidators::required)
                        .apply(JobTemplateValidator::templateExportData, ExportDataJob.class)
                        .pop();

            default:
                return ctx;
        }
    }

    private static ValidationContext templateJobType(JobType jobType, ValidationContext ctx) {

        if (!TEMPLATE_JOB_TYPES.contains(jobType)) {
            return ctx.error(String.format(
                    "A job template cannot hold a [%s] job, it must be one of %s",
                    jobType, TEMPLATE_JOB_TYPES));
        }

        return ctx;
    }

    private static ValidationContext templateRunModel(RunModelJob job, ValidationContext ctx) {

        ctx = ctx.push(RMJ_MODEL)
                .apply(CommonValidators::required)
                .apply(ObjectIdValidator::explicitObjectVersion, TagSelector.class)
                .pop();

        ctx = ctx.pushMap(RMJ_INPUTS)
                .applyMapValues(ObjectIdValidator::explicitObjectVersion, TagSelector.class)
                .pop();

        return noOutputs(ctx, RMJ_OUTPUTS, RMJ_PRIOR_OUTPUTS);
    }

    private static ValidationContext templateRunFlow(RunFlowJob job, ValidationContext ctx) {

        ctx = ctx.push(RFJ_FLOW)
                .apply(CommonValidators::required)
                .apply(ObjectIdValidator::explicitObjectVersion, TagSelector.class)
                .pop();

        ctx = ctx.pushMap(RFJ_MODELS)
                .applyMapValues(ObjectIdValidator::explicitObjectVersion, TagSelector.class)
                .pop();

        ctx = ctx.pushMap(RFJ_INPUTS)
                .applyMapValues(ObjectIdValidator::explicitObjectVersion, TagSelector.class)
                .pop();

        return noOutputs(ctx, RFJ_OUTPUTS, RFJ_PRIOR_OUTPUTS);
    }

    private static ValidationContext noOutputs(
            ValidationContext ctx,
            Descriptors.FieldDescriptor outputs,
            Descriptors.FieldDescriptor priorOutputs) {

        // Every launch is a new job whose outputs are new objects

        ctx = ctx.pushMap(outputs)
                .apply(JobTemplateValidator::emptyMap)
                .pop();

        return ctx.pushMap(priorOutputs)
                .apply(JobTemplateValidator::emptyMap)
                .pop();
    }

    private static ValidationContext templateImportData(ImportDataJob job, ValidationContext ctx) {

        return ctx.pushMap(IDJ_CAPTURES)
                .applyMapValues(JobTemplateValidator::templateCapture, CaptureSource.class)
                .pop();
    }

    private static ValidationContext templateCapture(CaptureSource capture, ValidationContext ctx) {

        return ctx.push(CS_SCHEMA_ID)
                .apply(CommonValidators::optional)
                .apply(ObjectIdValidator::explicitObjectVersion, TagSelector.class)
                .pop();
    }

    private static ValidationContext templateExportData(ExportDataJob job, ValidationContext ctx) {

        return ctx.pushMap(EDJ_PLACEMENTS)
                .applyMapValues(JobTemplateValidator::templatePlacement, PlacementTarget.class)
                .pop();
    }

    private static ValidationContext templatePlacement(PlacementTarget placement, ValidationContext ctx) {

        return ctx.push(PT_DATA_ID)
                .apply(CommonValidators::optional)
                .apply(ObjectIdValidator::explicitObjectVersion, TagSelector.class)
                .pop();
    }

    private static ValidationContext emptyMap(ValidationContext ctx) {

        if (ctx.parentMsg().getRepeatedFieldCount(ctx.field()) > 0)
            return ctx.error(String.format("A job template cannot hold [%s]", ctx.fieldName()));

        return ctx;
    }

    private static ValidationFunction.Basic argumentKindAllowed(boolean allowed, String kind, JobType jobType) {

        return ctx -> {

            if (!allowed && ctx.parentMsg().getRepeatedFieldCount(ctx.field()) > 0) {
                return ctx.error(String.format(
                        "A [%s] job template cannot have %s arguments", jobType, kind));
            }

            return ctx;
        };
    }

    private static ValidationContext argumentName(String name, ValidationContext ctx) {

        ctx = CommonValidators.identifier(name, ctx);

        if (ctx.failed())
            return ctx;

        return CommonValidators.notTracReserved(name, ctx);
    }

    private static ValidationContext parameterArgument(JobTemplateParameter arg, JobDefinition job, ValidationContext ctx) {

        var fixedParams = job.getJobType() == JobType.RUN_MODEL
                ? job.getRunModel().getParametersMap()
                : job.getRunFlow().getParametersMap();

        ctx = ctx.push(TPA_TARGET)
                .apply(CommonValidators::required)
                .apply(CommonValidators::identifier)
                .apply(targetNotFixed("parameter", fixedParams.keySet()))
                .pop();

        // Every parameter of a flow or model must have a value in the job, an optional argument needs one to fall back on

        ctx = ctx.push(TPA_DEFAULT_VALUE)
                .apply(CommonValidators.ifAndOnlyIf(arg.getOptional(), "the argument is optional"))
                .apply(TypeSystemValidator::value, Value.class)
                .pop();

        return ctx;
    }

    private static ValidationContext inputArgument(JobTemplateInput arg, JobDefinition job, ValidationContext ctx) {

        var fixedInputs = job.getJobType() == JobType.RUN_MODEL
                ? job.getRunModel().getInputsMap()
                : job.getRunFlow().getInputsMap();

        ctx = ctx.push(TI_TARGET)
                .apply(CommonValidators::required)
                .apply(CommonValidators::identifier)
                .apply(targetNotFixed("input", fixedInputs.keySet()))
                .pop();

        ctx = ctx.push(TI_DEFAULT_VALUE)
                .apply(CommonValidators.onlyIf(arg.getOptional(), "the argument is optional"))
                .apply(ObjectIdValidator::tagSelector, TagSelector.class)
                .apply(ObjectIdValidator::selectorType, TagSelector.class, INPUT_TYPES)
                .apply(ObjectIdValidator::explicitObjectVersion, TagSelector.class)
                .apply(defaultMatchesRestriction(arg.hasObjectId(), arg.getObjectId()), TagSelector.class)
                .pop();

        ctx = ctx.push(TI_OBJECT_ID)
                .apply(CommonValidators::optional)
                .apply(CommonValidators::uuid)
                .pop();

        return ctx;
    }

    private static ValidationContext modelArgument(JobTemplateModel arg, JobDefinition job, ValidationContext ctx) {

        var fixedModels = job.getRunFlow().getModelsMap();

        ctx = ctx.push(TM_TARGET)
                .apply(CommonValidators::required)
                .apply(CommonValidators::identifier)
                .apply(targetNotFixed("model", fixedModels.keySet()))
                .pop();

        ctx = ctx.push(TM_DEFAULT_VALUE)
                .apply(CommonValidators.onlyIf(arg.getOptional(), "the argument is optional"))
                .apply(ObjectIdValidator::tagSelector, TagSelector.class)
                .apply(ObjectIdValidator::selectorType, TagSelector.class, ObjectType.MODEL)
                .apply(ObjectIdValidator::explicitObjectVersion, TagSelector.class)
                .apply(defaultMatchesRestriction(arg.hasObjectId(), arg.getObjectId()), TagSelector.class)
                .pop();

        ctx = ctx.push(TM_OBJECT_ID)
                .apply(CommonValidators::optional)
                .apply(CommonValidators::uuid)
                .pop();

        return ctx;
    }

    private static ValidationContext pathArgument(JobTemplatePath arg, JobDefinition job, ValidationContext ctx) {

        var openPaths = new HashSet<String>();

        if (job.getJobType() == JobType.IMPORT_DATA) {
            job.getImportData().getCapturesMap().forEach((name, capture) -> {
                if (capture.hasLocation() && capture.getLocation().getStoragePath().isEmpty())
                    openPaths.add(name);
            });
        }
        else {
            job.getExportData().getPlacementsMap().forEach((name, placement) -> {
                if (placement.hasLocation() && placement.getLocation().getStoragePath().isEmpty())
                    openPaths.add(name);
            });
        }

        var targetKind = job.getJobType() == JobType.IMPORT_DATA ? "capture" : "placement";

        ctx = ctx.push(TPT_TARGET)
                .apply(CommonValidators::required)
                .apply(CommonValidators::identifier)
                .apply(pathTargetIsOpen(targetKind, openPaths))
                .pop();

        ctx = ctx.push(TPT_DEFAULT_VALUE)
                .apply(CommonValidators.onlyIf(arg.getOptional(), "the argument is optional"))
                .apply(CommonValidators::relativePath)
                .pop();

        return ctx;
    }

    private static ValidationFunction.Typed<String> targetNotFixed(String kind, Set<String> fixedTargets) {

        return (target, ctx) -> {

            if (fixedTargets.contains(target)) {
                return ctx.error(String.format(
                        "The %s [%s] has a fixed value in the job, an argument's target must be left out of the job",
                        kind, target));
            }

            return ctx;
        };
    }

    private static ValidationFunction.Typed<String> pathTargetIsOpen(String kind, Set<String> openPaths) {

        return (target, ctx) -> {

            if (!openPaths.contains(target)) {
                return ctx.error(String.format(
                        "A path argument must target a %s of the job with its storage path left out, [%s] is not one",
                        kind, target));
            }

            return ctx;
        };
    }

    private static ValidationFunction.Typed<TagSelector> defaultMatchesRestriction(boolean restricted, String objectId) {

        return (selector, ctx) -> {

            if (restricted && !selector.getObjectId().equals(objectId)) {
                return ctx.error(String.format(
                        "The default value must be a version of the restricted object [%s]", objectId));
            }

            return ctx;
        };
    }

    private static ValidationContext uniqueArgumentNames(JobTemplateDefinition msg, ValidationContext ctx) {

        var seen = new HashMap<String, String>();
        var maps = List.<Map.Entry<Descriptors.FieldDescriptor, Function<JobTemplateDefinition, Map<?, ?>>>>of(
                Map.entry(JT_PARAMETERS, JobTemplateDefinition::getParametersMap),
                Map.entry(JT_INPUTS, JobTemplateDefinition::getInputsMap),
                Map.entry(JT_MODELS, JobTemplateDefinition::getModelsMap),
                Map.entry(JT_PATHS, JobTemplateDefinition::getPathsMap));

        for (var map : maps) {

            ctx = ctx.pushMap(map.getKey(), map.getValue());

            for (var key : new TreeSet<>(map.getValue().apply(msg).keySet())) {

                var name = (String) key;

                var priorMap = seen.putIfAbsent(name, map.getKey().getName());

                if (priorMap != null) {
                    ctx = ctx.pushMapKey(name)
                            .error(String.format(
                                    "Argument name [%s] is used in both [%s] and [%s], an argument name must be unique",
                                    name, priorMap, map.getKey().getName()))
                            .pop();
                }
            }

            ctx = ctx.pop();
        }

        return ctx;
    }

    private static <T> ValidationContext uniqueTargets(
            Descriptors.FieldDescriptor field, Function<JobTemplateDefinition, Map<?, ?>> getMap,
            Map<String, T> arguments, Function<T, String> getTarget, ValidationContext ctx) {

        var seen = new HashMap<String, String>();

        ctx = ctx.pushMap(field, getMap);

        for (var arg : new TreeMap<>(arguments).entrySet()) {

            var target = getTarget.apply(arg.getValue());
            var priorArg = seen.putIfAbsent(target, arg.getKey());

            if (priorArg != null && !target.isEmpty()) {
                ctx = ctx.pushMapKey(arg.getKey())
                        .error(String.format(
                                "Arguments [%s] and [%s] both target [%s], each target is filled by one argument",
                                priorArg, arg.getKey(), target))
                        .pop();
            }
        }

        return ctx.pop();
    }
}
