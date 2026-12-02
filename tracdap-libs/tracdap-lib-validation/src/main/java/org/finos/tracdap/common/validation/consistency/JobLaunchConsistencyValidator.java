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
import org.finos.tracdap.common.validation.core.ValidationContext;
import org.finos.tracdap.common.validation.core.ValidationType;
import org.finos.tracdap.common.validation.core.Validator;
import org.finos.tracdap.metadata.*;

import com.google.protobuf.Descriptors;

import java.util.*;
import java.util.function.Function;

import static org.finos.tracdap.common.validation.core.ValidatorUtils.field;


/**
 * Consistency validation for a launch request, against the job template it names.
 *
 * <p>The metadata bundle holds the template, keyed by the selector in the request.
 * This checks the arguments only: the job built from them is validated as any job is.</p>
 */
@Validator(type = ValidationType.CONSISTENCY)
public class JobLaunchConsistencyValidator {

    private static final Descriptors.Descriptor JOB_LAUNCH_REQUEST;
    private static final Descriptors.FieldDescriptor JLR_TEMPLATE;
    private static final Descriptors.FieldDescriptor JLR_JOB_TYPE;
    private static final Descriptors.FieldDescriptor JLR_PARAMETERS;
    private static final Descriptors.FieldDescriptor JLR_INPUTS;
    private static final Descriptors.FieldDescriptor JLR_MODELS;
    private static final Descriptors.FieldDescriptor JLR_PATHS;

    static {

        JOB_LAUNCH_REQUEST = JobLaunchRequest.getDescriptor();
        JLR_TEMPLATE = field(JOB_LAUNCH_REQUEST, JobLaunchRequest.TEMPLATE_FIELD_NUMBER);
        JLR_JOB_TYPE = field(JOB_LAUNCH_REQUEST, JobLaunchRequest.JOBTYPE_FIELD_NUMBER);
        JLR_PARAMETERS = field(JOB_LAUNCH_REQUEST, JobLaunchRequest.PARAMETERS_FIELD_NUMBER);
        JLR_INPUTS = field(JOB_LAUNCH_REQUEST, JobLaunchRequest.INPUTS_FIELD_NUMBER);
        JLR_MODELS = field(JOB_LAUNCH_REQUEST, JobLaunchRequest.MODELS_FIELD_NUMBER);
        JLR_PATHS = field(JOB_LAUNCH_REQUEST, JobLaunchRequest.PATHS_FIELD_NUMBER);
    }

    @Validator
    public static ValidationContext jobLaunch(JobLaunchRequest msg, ValidationContext ctx) {

        var templateObj = ctx.getMetadataBundle().hasObject(msg.getTemplate())
                ? ctx.getMetadataBundle().getObject(msg.getTemplate(), false)
                : null;

        if (templateObj == null) {
            return ctx.push(JLR_TEMPLATE)
                    .error("Job template is not available for [" + msg.getTemplate().getObjectId() + "]")
                    .pop();
        }

        var template = templateObj.getJobTemplate();
        var templateJobType = template.getJob().getJobType();

        if (msg.getJobType() != templateJobType) {
            return ctx.push(JLR_JOB_TYPE)
                    .error(String.format(
                            "Job type [%s] does not match the job template, which is [%s]",
                            msg.getJobType(), templateJobType))
                    .pop();
        }

        var kinds = new HashMap<String, String>();
        template.getParametersMap().keySet().forEach(name -> kinds.put(name, "parameter"));
        template.getInputsMap().keySet().forEach(name -> kinds.put(name, "input"));
        template.getModelsMap().keySet().forEach(name -> kinds.put(name, "model"));
        template.getPathsMap().keySet().forEach(name -> kinds.put(name, "path"));

        ctx = arguments(JLR_PARAMETERS, JobLaunchRequest::getParametersMap, "parameter", msg.getParametersMap(), template.getParametersMap(),
                JobTemplateParameter::getOptional, (n, v, a, c) -> c, kinds, ctx);

        ctx = arguments(JLR_INPUTS, JobLaunchRequest::getInputsMap, "input", msg.getInputsMap(), template.getInputsMap(),
                JobTemplateInput::getOptional, JobLaunchConsistencyValidator::inputRestriction, kinds, ctx);

        ctx = arguments(JLR_MODELS, JobLaunchRequest::getModelsMap, "model", msg.getModelsMap(), template.getModelsMap(),
                JobTemplateModel::getOptional, JobLaunchConsistencyValidator::modelRestriction, kinds, ctx);

        ctx = arguments(JLR_PATHS, JobLaunchRequest::getPathsMap, "path", msg.getPathsMap(), template.getPathsMap(),
                JobTemplatePath::getOptional, (n, v, a, c) -> c, kinds, ctx);

        return ctx;
    }

    private static <T, A> ValidationContext arguments(
            Descriptors.FieldDescriptor field, Function<JobLaunchRequest, Map<?, ?>> getMap, String kind,
            Map<String, T> supplied, Map<String, A> declared,
            Function<A, Boolean> isOptional,
            ArgumentCheck<T, A> check,
            Map<String, String> kinds,
            ValidationContext ctx) {

        ctx = ctx.pushMap(field, getMap);

        for (var value : new TreeMap<>(supplied).entrySet()) {

            var name = value.getKey();
            var arg = declared.get(name);

            ctx = ctx.pushMapKey(name);

            if (arg != null) {
                ctx = check.apply(name, value.getValue(), arg, ctx);
            }
            else if (kinds.containsKey(name)) {
                ctx = ctx.error(String.format(
                        "Argument [%s] is a %s argument, it cannot be given as a %s",
                        name, kinds.get(name), kind));
            }
            else {
                ctx = ctx.error(String.format("Unknown argument [%s], the job template has no such argument", name));
            }

            ctx = ctx.pop();
        }

        for (var arg : new TreeMap<>(declared).entrySet()) {

            if (!supplied.containsKey(arg.getKey()) && !isOptional.apply(arg.getValue()))
                ctx = ctx.error(String.format("Missing required argument [%s]", arg.getKey()));
        }

        return ctx.pop();
    }

    private static ValidationContext inputRestriction(String name, TagSelector value, JobTemplateInput arg, ValidationContext ctx) {

        return restriction(name, value, arg.hasObjectId(), arg.getObjectId(), ctx);
    }

    private static ValidationContext modelRestriction(String name, TagSelector value, JobTemplateModel arg, ValidationContext ctx) {

        return restriction(name, value, arg.hasObjectId(), arg.getObjectId(), ctx);
    }

    private static ValidationContext restriction(String name, TagSelector value, boolean restricted, String objectId, ValidationContext ctx) {

        if (restricted && !value.getObjectId().equals(objectId)) {
            return ctx.error(String.format(
                    "Argument [%s] must be a version of object [%s]", name, objectId));
        }

        return ctx;
    }

    @FunctionalInterface
    private interface ArgumentCheck<T, A> {
        ValidationContext apply(String name, T value, A arg, ValidationContext ctx);
    }
}
