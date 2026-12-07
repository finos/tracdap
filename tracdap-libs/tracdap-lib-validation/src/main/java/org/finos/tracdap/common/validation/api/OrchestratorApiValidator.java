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
import org.finos.tracdap.common.validation.core.ValidationContext;
import org.finos.tracdap.common.validation.core.ValidationType;
import org.finos.tracdap.common.validation.core.Validator;
import org.finos.tracdap.common.validation.static_.*;
import org.finos.tracdap.metadata.*;

import com.google.protobuf.Descriptors;

import java.util.List;

import static org.finos.tracdap.common.validation.core.ValidatorUtils.field;


@Validator(type = ValidationType.STATIC, serviceFile = OrchestratorServiceProto.class, serviceName = TracOrchestratorApiGrpc.SERVICE_NAME)
public class OrchestratorApiValidator {

    private static final Descriptors.Descriptor JOB_REQUEST;
    private static final Descriptors.FieldDescriptor JR_TENANT;
    private static final Descriptors.FieldDescriptor JR_JOB;
    private static final Descriptors.FieldDescriptor JR_JOB_ATTRS;

    private static final Descriptors.Descriptor JOB_LAUNCH_REQUEST;
    private static final Descriptors.FieldDescriptor JLR_TENANT;
    private static final Descriptors.FieldDescriptor JLR_TEMPLATE;
    private static final Descriptors.FieldDescriptor JLR_JOB_TYPE;
    private static final Descriptors.FieldDescriptor JLR_PARAMETERS;
    private static final Descriptors.FieldDescriptor JLR_INPUTS;
    private static final Descriptors.FieldDescriptor JLR_MODELS;
    private static final Descriptors.FieldDescriptor JLR_PATHS;
    private static final Descriptors.FieldDescriptor JLR_JOB_ATTRS;
    private static final Descriptors.FieldDescriptor JLR_CONTEXT;
    private static final Descriptors.FieldDescriptor JLR_CONTEXT_PART;

    private static final Descriptors.Descriptor METADATA_WRITE_REQUEST;
    private static final Descriptors.FieldDescriptor MWR_OBJECT_TYPE;

    private static final Descriptors.Descriptor JOB_STATUS_REQUEST;
    private static final Descriptors.FieldDescriptor JSR_TENANT;
    private static final Descriptors.FieldDescriptor JSR_SELECTOR;

    static {

        JOB_REQUEST = JobRequest.getDescriptor();
        JR_TENANT = field(JOB_REQUEST, JobRequest.TENANT_FIELD_NUMBER);
        JR_JOB = field(JOB_REQUEST, JobRequest.JOB_FIELD_NUMBER);
        JR_JOB_ATTRS = field(JOB_REQUEST, JobRequest.JOBATTRS_FIELD_NUMBER);

        JOB_LAUNCH_REQUEST = JobLaunchRequest.getDescriptor();
        JLR_TENANT = field(JOB_LAUNCH_REQUEST, JobLaunchRequest.TENANT_FIELD_NUMBER);
        JLR_TEMPLATE = field(JOB_LAUNCH_REQUEST, JobLaunchRequest.TEMPLATE_FIELD_NUMBER);
        JLR_JOB_TYPE = field(JOB_LAUNCH_REQUEST, JobLaunchRequest.JOBTYPE_FIELD_NUMBER);
        JLR_PARAMETERS = field(JOB_LAUNCH_REQUEST, JobLaunchRequest.PARAMETERS_FIELD_NUMBER);
        JLR_INPUTS = field(JOB_LAUNCH_REQUEST, JobLaunchRequest.INPUTS_FIELD_NUMBER);
        JLR_MODELS = field(JOB_LAUNCH_REQUEST, JobLaunchRequest.MODELS_FIELD_NUMBER);
        JLR_PATHS = field(JOB_LAUNCH_REQUEST, JobLaunchRequest.PATHS_FIELD_NUMBER);
        JLR_JOB_ATTRS = field(JOB_LAUNCH_REQUEST, JobLaunchRequest.JOBATTRS_FIELD_NUMBER);
        JLR_CONTEXT = field(JOB_LAUNCH_REQUEST, JobLaunchRequest.CONTEXT_FIELD_NUMBER);
        JLR_CONTEXT_PART = field(JOB_LAUNCH_REQUEST, JobLaunchRequest.CONTEXTPART_FIELD_NUMBER);

        METADATA_WRITE_REQUEST = MetadataWriteRequest.getDescriptor();
        MWR_OBJECT_TYPE = field(METADATA_WRITE_REQUEST, MetadataWriteRequest.OBJECTTYPE_FIELD_NUMBER);

        JOB_STATUS_REQUEST = JobStatusRequest.getDescriptor();
        JSR_TENANT = field(JOB_STATUS_REQUEST, JobStatusRequest.TENANT_FIELD_NUMBER);
        JSR_SELECTOR = field(JOB_STATUS_REQUEST, JobStatusRequest.SELECTOR_FIELD_NUMBER);
    }

    @Validator(method = "validateJob")
    public static ValidationContext validateJob(JobRequest msg, ValidationContext ctx) {

        return validateOrSubmit(msg, ctx);
    }

    @Validator(method = "submitJob")
    public static ValidationContext submitJob(JobRequest msg, ValidationContext ctx) {

        return validateOrSubmit(msg, ctx);
    }

    private static ValidationContext validateOrSubmit(JobRequest msg, ValidationContext ctx) {

        ctx = ctx.push(JR_TENANT)
                .apply(CommonValidators::required)
                .apply(CommonValidators::identifier)
                .pop();

        ctx = ctx.push(JR_JOB)
                .apply(CommonValidators::required)
                .apply(JobValidator::jobRequest, JobDefinition.class)
                .pop();

        ctx = ctx.pushRepeated(JR_JOB_ATTRS)
                .applyRepeated(TagUpdateValidator::tagUpdate, TagUpdate.class)
                .applyRepeated(TagUpdateValidator::reservedAttrs, TagUpdate.class, false)
                .pop();

        return ctx;
    }

    @Validator(method = "createJobTemplate")
    public static ValidationContext createJobTemplate(MetadataWriteRequest msg, ValidationContext ctx) {

        ctx = MetadataApiValidator.createObject(msg, ctx, MetadataApiValidator.PUBLIC_API, null);

        return ctx.push(MWR_OBJECT_TYPE)
                .apply(CommonValidators.equalTo(ObjectType.JOB_TEMPLATE, "The object type must be JOB_TEMPLATE"), ObjectType.class)
                .pop();
    }

    @Validator(method = "updateJobTemplate")
    public static ValidationContext updateJobTemplate(MetadataWriteRequest msg, ValidationContext ctx) {

        ctx = MetadataApiValidator.updateObject(msg, ctx, MetadataApiValidator.PUBLIC_API, null);

        return ctx.push(MWR_OBJECT_TYPE)
                .apply(CommonValidators.equalTo(ObjectType.JOB_TEMPLATE, "The object type must be JOB_TEMPLATE"), ObjectType.class)
                .pop();
    }

    @Validator(method = "validateLaunch")
    public static ValidationContext validateLaunch(JobLaunchRequest msg, ValidationContext ctx) {

        return validateOrLaunch(msg, ctx);
    }

    @Validator(method = "launchJob")
    public static ValidationContext launchJob(JobLaunchRequest msg, ValidationContext ctx) {

        return validateOrLaunch(msg, ctx);
    }

    private static ValidationContext validateOrLaunch(JobLaunchRequest msg, ValidationContext ctx) {

        ctx = ctx.push(JLR_TENANT)
                .apply(CommonValidators::required)
                .apply(CommonValidators::identifier)
                .pop();

        ctx = ctx.push(JLR_TEMPLATE)
                .apply(CommonValidators::required)
                .apply(ObjectIdValidator::tagSelector, TagSelector.class)
                .apply(ObjectIdValidator::selectorType, TagSelector.class, ObjectType.JOB_TEMPLATE)
                .apply(ObjectIdValidator::explicitObjectVersion, TagSelector.class)
                .apply(ObjectIdValidator::latestTag, TagSelector.class)
                .pop();

        ctx = ctx.push(JLR_JOB_TYPE)
                .apply(CommonValidators::required)
                .apply(CommonValidators::nonZeroEnum, JobType.class)
                .pop();

        ctx = ctx.pushMap(JLR_PARAMETERS)
                .applyMapKeys(CommonValidators::identifier)
                .applyMapValues(TypeSystemValidator::value, Value.class)
                .pop();

        ctx = ctx.pushMap(JLR_INPUTS)
                .applyMapKeys(CommonValidators::identifier)
                .applyMapValues(ObjectIdValidator::tagSelector, TagSelector.class)
                .applyMapValues(ObjectIdValidator::selectorType, TagSelector.class, List.of(ObjectType.DATA, ObjectType.FILE))
                .applyMapValues(ObjectIdValidator::explicitObjectVersion, TagSelector.class)
                .pop();

        ctx = ctx.pushMap(JLR_MODELS)
                .applyMapKeys(CommonValidators::identifier)
                .applyMapValues(ObjectIdValidator::tagSelector, TagSelector.class)
                .applyMapValues(ObjectIdValidator::selectorType, TagSelector.class, ObjectType.MODEL)
                .applyMapValues(ObjectIdValidator::explicitObjectVersion, TagSelector.class)
                .pop();

        ctx = ctx.pushMap(JLR_PATHS)
                .applyMapKeys(CommonValidators::identifier)
                .applyMapValues(CommonValidators::relativePath, String.class)
                .pop();

        ctx = ctx.pushRepeated(JLR_JOB_ATTRS)
                .applyRepeated(TagUpdateValidator::tagUpdate, TagUpdate.class)
                .applyRepeated(TagUpdateValidator::reservedAttrs, TagUpdate.class, false)
                .pop();

        ctx = ctx.push(JLR_CONTEXT)
                .apply(CommonValidators::optional)
                .apply(ObjectIdValidator::tagSelector, TagSelector.class)
                .apply(ObjectIdValidator::selectorType, TagSelector.class, ObjectType.CUSTOM)
                .apply(ObjectIdValidator::explicitObjectVersion, TagSelector.class)
                .pop();

        ctx = ctx.push(JLR_CONTEXT_PART)
                .apply(CommonValidators.onlyIf(msg.hasContext(), "a context is given"))
                .apply(CommonValidators::identifier)
                .apply(CommonValidators::notTracReserved)
                .pop();

        return ctx;
    }

    @Validator(method = "checkJob")
    public static ValidationContext checkJob(JobStatusRequest msg, ValidationContext ctx) {

        ctx = ctx.push(JSR_TENANT)
                .apply(CommonValidators::required)
                .apply(CommonValidators::identifier)
                .pop();

        ctx = ctx.push(JSR_SELECTOR)
                .apply(CommonValidators::required)
                .apply(ObjectIdValidator::tagSelector, TagSelector.class)
                .apply(ObjectIdValidator::selectorType, TagSelector.class, ObjectType.JOB)
                .pop();

        return ctx;
    }
}
