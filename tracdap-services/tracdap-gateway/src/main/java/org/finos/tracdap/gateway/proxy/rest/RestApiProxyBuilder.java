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

import org.finos.tracdap.common.exception.ENetworkHttp;
import org.finos.tracdap.common.util.LoggingHelpers;
import org.finos.tracdap.gateway.exec.Route;
import org.finos.tracdap.gateway.proxy.http.Http1to2Proxy;
import org.finos.tracdap.gateway.proxy.http.Http2FlowControl;
import org.finos.tracdap.gateway.proxy.http.HttpProtocol;
import org.finos.tracdap.gateway.routing.CoreRouterLink;

import io.netty.channel.*;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http2.Http2FrameCodecBuilder;
import io.netty.handler.codec.http2.Http2FrameLogger;
import io.netty.handler.codec.http2.Http2Settings;
import io.netty.handler.logging.LogLevel;

import org.slf4j.Logger;


public class RestApiProxyBuilder extends ChannelInitializer<Channel> {

    private static final ThreadLocal<Logger> logMap = new ThreadLocal<>();
    private final Logger log = LoggingHelpers.threadLocalLogger(this, logMap);

    private final Route routeConfig;
    private final CoreRouterLink routerLink;
    private final int connId;
    private final HttpProtocol httpProtocol;

    public RestApiProxyBuilder(
            Route routeConfig,
            CoreRouterLink routerLink,
            int connId,
            HttpProtocol httpProtocol) {

        this.routeConfig = routeConfig;
        this.routerLink = routerLink;
        this.connId = connId;
        this.httpProtocol = httpProtocol;
    }

    @Override
    protected void initChannel(Channel channel) {

        log.info("conn = {}, Init REST proxy channel", connId);

        var pipeline = channel.pipeline();

        // HTTP/2 Codec, required for channels using the HTTP frame objects

        var initialSettings = new Http2Settings()
                .maxFrameSize(16 * 1024);

        var target = String.format("%s:%d",
                routeConfig.getConfig().getTarget().getHost(),
                routeConfig.getConfig().getTarget().getPort());

        var http2CodecBuilder = Http2FrameCodecBuilder.forClient()
                .initialSettings(initialSettings)
                .autoAckSettingsFrame(true)
                .autoAckPingFrame(true);

        // For trace logging, add an HTTP/2 frame logger
        // Use DEBUG level, setting log level = TRACE on the frame logger logs the content of data frames
        if (log.isTraceEnabled())
            http2CodecBuilder.frameLogger(new Http2FrameLogger(LogLevel.DEBUG));

        var http2Codec = http2CodecBuilder.build();

        var http2FlowControl = new Http2FlowControl(connId, target, initialSettings);

        pipeline.addLast(http2Codec);
        pipeline.addLast(http2FlowControl);

        // REST proxy

        // TODO: Build this after reading service config and pass it in
        var restApiConfig = routeConfig.getRestMethods();
        var restApiProxy = new RestApiProxy(restApiConfig);
        pipeline.addLast(restApiProxy);

        // Router link

        if (httpProtocol == HttpProtocol.HTTP_1_0 || httpProtocol == HttpProtocol.HTTP_1_1) {

            pipeline.addLast(new Http1to2Proxy(routeConfig.getConfig(), connId));
            pipeline.addLast(routerLink);
        }
        else {

            var message = String.format(
                    "HTTP protocol version [%s] is not supported for target [%s]",
                    httpProtocol.name(), routeConfig.getConfig().getRouteName());

            throw new ENetworkHttp(HttpResponseStatus.HTTP_VERSION_NOT_SUPPORTED.code(), message);
        }
    }
}
