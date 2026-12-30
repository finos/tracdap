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

package org.finos.tracdap.common.orch;

import org.finos.tracdap.common.cache.IJobCacheManager;
import org.finos.tracdap.common.cache.jdbc.JdbcJobCacheManager;
import org.finos.tracdap.common.cache.local.LocalJobCacheManager;
import org.finos.tracdap.common.config.ConfigManager;
import org.finos.tracdap.common.db.JdbcSetup;
import org.finos.tracdap.common.exception.EPluginNotAvailable;
import org.finos.tracdap.common.exec.IBatchExecutor;
import org.finos.tracdap.common.exec.local.LocalCgroupExecutor;
import org.finos.tracdap.common.exec.local.LocalSudoExecutor;
import org.finos.tracdap.common.exec.local.LocalUnisolatedExecutor;
import org.finos.tracdap.common.plugin.PluginServiceInfo;
import org.finos.tracdap.common.plugin.TracPlugin;

import java.util.List;
import java.util.Properties;


public class CoreOrchestratorPlugin extends TracPlugin {

    private static final String PLUGIN_NAME = "CORE_ORCHESTRATOR";

    private static final String LOCAL_UNISOLATED_EXECUTOR_NAME = "LOCAL_UNISOLATED_EXECUTOR";
    private static final String LOCAL_CGROUP_EXECUTOR_NAME = "LOCAL_CGROUP_EXECUTOR";
    private static final String LOCAL_SUDO_EXECUTOR_NAME = "LOCAL_SUDO_EXECUTOR";
    private static final String LOCAL_JOB_CACHE_NAME = "LOCAL_JOB_CACHE";
    private static final String JDBC_JOB_CACHE_NAME = "JDBC_JIB_CACHE";

    private static final List<PluginServiceInfo> psi = List.of(
            new PluginServiceInfo(IBatchExecutor.class, LOCAL_UNISOLATED_EXECUTOR_NAME, List.of("LOCAL_UNISOLATED", "LOCAL")),
            new PluginServiceInfo(IBatchExecutor.class, LOCAL_CGROUP_EXECUTOR_NAME, List.of("LOCAL_CGROUP")),
            new PluginServiceInfo(IBatchExecutor.class, LOCAL_SUDO_EXECUTOR_NAME, List.of("LOCAL_SUDO")),
            new PluginServiceInfo(IJobCacheManager.class, LOCAL_JOB_CACHE_NAME, List.of("LOCAL")),
            new PluginServiceInfo(IJobCacheManager.class, JDBC_JOB_CACHE_NAME, List.of("JDBC", "SQL")));


    @Override
    public String pluginName() {
        return PLUGIN_NAME;
    }

    @Override
    public List<PluginServiceInfo> serviceInfo() {
        return psi;
    }

    @Override @SuppressWarnings("unchecked")
    protected <T> T createService(String serviceName, Properties properties, ConfigManager configManager) {

        switch (serviceName) {

            case LOCAL_UNISOLATED_EXECUTOR_NAME:
                return (T) new LocalUnisolatedExecutor(properties);

            case LOCAL_CGROUP_EXECUTOR_NAME:
                return (T) new LocalCgroupExecutor(properties);

            case LOCAL_SUDO_EXECUTOR_NAME:
                return (T) new LocalSudoExecutor(properties);

            case LOCAL_JOB_CACHE_NAME:
                return (T) new LocalJobCacheManager();

            case JDBC_JOB_CACHE_NAME:

                var dialect = JdbcSetup.getSqlDialect(properties);
                var datasource = JdbcSetup.createDatasource(properties);

                return (T) new JdbcJobCacheManager(datasource, dialect);

            default:

                var message = String.format(
                        "Plugin [%s] does not support the service [%s]",
                        pluginName(), serviceName);

                throw new EPluginNotAvailable(message);
        }
    }
}
