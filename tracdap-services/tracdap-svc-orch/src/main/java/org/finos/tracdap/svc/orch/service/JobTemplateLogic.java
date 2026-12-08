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
package org.finos.tracdap.svc.orch.service;

import org.finos.tracdap.api.JobLaunchRequest;
import org.finos.tracdap.common.exception.EConsistencyValidation;
import org.finos.tracdap.common.exception.EInputValidation;
import org.finos.tracdap.common.exception.EValidation;
import org.finos.tracdap.metadata.*;

import java.util.HashMap;
import java.util.Map;


/**
 * Builds jobs from job templates.
 */
class JobTemplateLogic {

    private JobTemplateLogic() {}

    /**
     * A data file path that passes the static checks of a storage path, standing in for a path argument at save.
     * Each target has its own, so no two captures or placements share a path.
     * The checks that depend on the path itself are made on the launched job.
     */
    static String pathArgumentPlaceholder(String target) {
        return "template_path_argument_" + target + ".parquet";
    }

    /**
     * The template's job with each path argument filled by its default, or a placeholder, for static validation at save.
     */
    static JobDefinition staticCheckJob(JobTemplateDefinition template) {

        var paths = new java.util.HashMap<String, String>();

        for (var arg : template.getPathsMap().values()) {
            var path = arg.hasDefaultValue() ? arg.getDefaultValue() : pathArgumentPlaceholder(arg.getTarget());
            paths.put(arg.getTarget(), path);
        }

        return fillPaths(template.getJob(), paths);
    }

    /**
     * The job launched from a template, with each argument filled by the value supplied or its default,
     * and the context and context part of the launch request.
     *
     * An optional argument with no value and no default leaves its target out of the job.
     */
    static JobDefinition buildJob(JobTemplateDefinition template, JobLaunchRequest request) {

        var job = fillArguments(template, request).toBuilder();

        if (request.hasContext())
            job.setContext(request.getContext());

        if (request.hasContextPart())
            job.setContextPart(request.getContextPart());

        return job.build();
    }

    private static JobDefinition fillArguments(JobTemplateDefinition template, JobLaunchRequest request) {

        var job = template.getJob();

        switch (job.getJobType()) {

            case RUN_FLOW: {

                var runFlow = job.getRunFlow().toBuilder();

                for (var arg : template.getParametersMap().entrySet()) {
                    var value = request.getParametersMap().get(arg.getKey());
                    if (value == null && arg.getValue().hasDefaultValue()) value = arg.getValue().getDefaultValue();
                    if (value != null) runFlow.putParameters(arg.getValue().getTarget(), value);
                }

                for (var arg : template.getInputsMap().entrySet()) {
                    var value = request.getInputsMap().get(arg.getKey());
                    if (value != null) runFlow.putInputs(arg.getValue().getTarget(), value);
                }

                for (var arg : template.getModelsMap().entrySet()) {
                    var value = request.getModelsMap().get(arg.getKey());
                    if (value != null) runFlow.putModels(arg.getValue().getTarget(), value);
                }

                return job.toBuilder().setRunFlow(runFlow).build();
            }

            case RUN_MODEL: {

                var runModel = job.getRunModel().toBuilder();

                for (var arg : template.getParametersMap().entrySet()) {
                    var value = request.getParametersMap().get(arg.getKey());
                    if (value == null && arg.getValue().hasDefaultValue()) value = arg.getValue().getDefaultValue();
                    if (value != null) runModel.putParameters(arg.getValue().getTarget(), value);
                }

                for (var arg : template.getInputsMap().entrySet()) {
                    var value = request.getInputsMap().get(arg.getKey());
                    if (value != null) runModel.putInputs(arg.getValue().getTarget(), value);
                }

                return job.toBuilder().setRunModel(runModel).build();
            }

            case IMPORT_DATA:
            case EXPORT_DATA: {

                var paths = new java.util.HashMap<String, String>();

                for (var arg : template.getPathsMap().entrySet()) {
                    var value = request.getPathsMap().get(arg.getKey());
                    if (value == null && arg.getValue().hasDefaultValue()) value = arg.getValue().getDefaultValue();
                    paths.put(arg.getValue().getTarget(), value);
                }

                return fillPaths(job, paths);
            }

            default:
                return job;
        }
    }

    /**
     * A validation error on a job launched from a template, with each item about an argument's target
     * reported against the argument, as named in the launch request.
     */
    static EValidation argumentErrors(JobTemplateDefinition template, EValidation error) {

        var details = error.getDetails();

        if (details == null || details.getItemsCount() == 0)
            return error;

        var targetPaths = targetPaths(template);
        var mapped = details.toBuilder().clearItems();
        var anyMapped = false;

        for (var item : details.getItemsList()) {

            var fieldPath = item.getFieldPath().startsWith("job.")
                    ? item.getFieldPath().substring("job.".length())
                    : item.getFieldPath();

            var argument = targetPaths.entrySet().stream()
                    .filter(target -> fieldPath.equals(target.getKey())
                            || fieldPath.startsWith(target.getKey() + ".")
                            || fieldPath.startsWith(target.getKey() + "["))
                    .map(Map.Entry::getValue)
                    .findFirst();

            if (argument.isPresent()) {
                anyMapped = true;
                mapped.addItems(item.toBuilder()
                        .setFieldPath(argument.get().path)
                        .setDetail(String.format("Argument [%s]: %s", argument.get().name, item.getDetail())));
            }
            else {
                mapped.addItems(item);
            }
        }

        if (!anyMapped)
            return error;

        if (error instanceof EInputValidation)
            return new EInputValidation(error.getMessage(), mapped.build());

        if (error instanceof EConsistencyValidation)
            return new EConsistencyValidation(error.getMessage(), mapped.build());

        return error;
    }

    private static Map<String, ArgumentRef> targetPaths(JobTemplateDefinition template) {

        var paths = new HashMap<String, ArgumentRef>();
        var jobType = template.getJob().getJobType();

        var runPrefix = jobType == JobType.RUN_FLOW ? "runFlow" : "runModel";

        template.getParametersMap().forEach((name, arg) -> paths.put(
                runPrefix + ".parameters[" + arg.getTarget() + "]", new ArgumentRef(name, "parameters[" + name + "]")));

        template.getInputsMap().forEach((name, arg) -> paths.put(
                runPrefix + ".inputs[" + arg.getTarget() + "]", new ArgumentRef(name, "inputs[" + name + "]")));

        template.getModelsMap().forEach((name, arg) -> paths.put(
                "runFlow.models[" + arg.getTarget() + "]", new ArgumentRef(name, "models[" + name + "]")));

        var pathPrefix = jobType == JobType.IMPORT_DATA ? "importData.captures" : "exportData.placements";

        template.getPathsMap().forEach((name, arg) -> paths.put(
                pathPrefix + "[" + arg.getTarget() + "]", new ArgumentRef(name, "paths[" + name + "]")));

        return paths;
    }

    private static class ArgumentRef {

        final String name;
        final String path;

        ArgumentRef(String name, String path) {
            this.name = name;
            this.path = path;
        }
    }

    // A null path leaves the capture or placement out of the job
    private static JobDefinition fillPaths(JobDefinition job, Map<String, String> paths) {

        if (job.getJobType() == JobType.IMPORT_DATA) {

            var importData = job.getImportData().toBuilder();

            for (var path : paths.entrySet()) {

                if (!importData.containsCaptures(path.getKey()))
                    continue;

                if (path.getValue() == null) {
                    importData.removeCaptures(path.getKey());
                    continue;
                }

                var capture = importData.getCapturesOrThrow(path.getKey()).toBuilder();
                capture.getLocationBuilder().setStoragePath(path.getValue());
                importData.putCaptures(path.getKey(), capture.build());
            }

            return job.toBuilder().setImportData(importData).build();
        }

        if (job.getJobType() == JobType.EXPORT_DATA) {

            var exportData = job.getExportData().toBuilder();

            for (var path : paths.entrySet()) {

                if (!exportData.containsPlacements(path.getKey()))
                    continue;

                if (path.getValue() == null) {
                    exportData.removePlacements(path.getKey());
                    continue;
                }

                var placement = exportData.getPlacementsOrThrow(path.getKey()).toBuilder();
                placement.getLocationBuilder().setStoragePath(path.getValue());
                exportData.putPlacements(path.getKey(), placement.build());
            }

            return job.toBuilder().setExportData(exportData).build();
        }

        return job;
    }
}
