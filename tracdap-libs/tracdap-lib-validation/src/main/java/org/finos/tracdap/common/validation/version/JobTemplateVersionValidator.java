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
package org.finos.tracdap.common.validation.version;

import org.finos.tracdap.common.validation.core.ValidationContext;
import org.finos.tracdap.common.validation.core.ValidationType;
import org.finos.tracdap.common.validation.core.Validator;
import org.finos.tracdap.metadata.JobDefinition;
import org.finos.tracdap.metadata.JobTemplateDefinition;
import org.finos.tracdap.metadata.JobType;
import org.finos.tracdap.metadata.TagSelector;

@Validator(type = ValidationType.VERSION)
public class JobTemplateVersionValidator {

    @Validator
    public static ValidationContext jobTemplateVersion(JobTemplateDefinition current, JobTemplateDefinition prior, ValidationContext ctx) {

        // A job template keeps its job type and its flow or model across versions, a different one is a new template

        var currentJob = current.getJob();
        var priorJob = prior.getJob();

        if (currentJob.getJobType() != priorJob.getJobType()) {
            return ctx.error(String.format(
                    "The job type of a job template cannot change, from [%s] to [%s]: a different job type is a new template",
                    priorJob.getJobType(), currentJob.getJobType()));
        }

        var currentTarget = targetObjectId(currentJob);
        var priorTarget = targetObjectId(priorJob);

        if (!currentTarget.equals(priorTarget)) {

            var targetKind = currentJob.getJobType() == JobType.RUN_FLOW ? "flow" : "model";

            return ctx.error(String.format(
                    "The %s of a job template cannot change, from [%s] to [%s]: a different %s is a new template",
                    targetKind, priorTarget, currentTarget, targetKind));
        }

        return ctx;
    }

    private static String targetObjectId(JobDefinition job) {

        TagSelector target;

        if (job.getJobType() == JobType.RUN_FLOW)
            target = job.getRunFlow().getFlow();
        else if (job.getJobType() == JobType.RUN_MODEL)
            target = job.getRunModel().getModel();
        else
            return "";

        return target.getObjectId();
    }
}
