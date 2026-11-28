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

package org.finos.tracdap.gateway;

import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.*;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;


/**
 * Redirects all plaintext HTTP requests to the gateway's configured HTTPS origin using 308 Permanent Redirect.
 *
 * <p>Always redirects to the statically configured {@code targetOrigin} rather than trusting the inbound
 * {@code Host} header, preventing host-header injection and open redirects.</p>
 */
public class HttpsRedirectHandler extends SimpleChannelInboundHandler<HttpObject> {

    private static final Logger log = LoggerFactory.getLogger(HttpsRedirectHandler.class);

    private final String targetOrigin;

    public HttpsRedirectHandler(String targetOrigin) {
        this.targetOrigin = targetOrigin;
    }

    @Override
    protected void channelRead0(@Nonnull ChannelHandlerContext ctx, @Nonnull HttpObject msg) {

        if (msg instanceof HttpRequest) {
            handleRequest(ctx, (HttpRequest) msg);
        }
        // Any trailing HttpContent chunks are ignored and released by SimpleChannelInboundHandler
    }

    private void handleRequest(ChannelHandlerContext ctx, HttpRequest req) {

        var uri = req.uri();

        if (!isSafeOriginFormUri(uri)) {

            log.warn("Rejecting malformed HTTP redirect target URI: [{}]", uri);

            var badRequest = new DefaultFullHttpResponse(
                    req.protocolVersion(),
                    HttpResponseStatus.BAD_REQUEST,
                    Unpooled.EMPTY_BUFFER);

            badRequest.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, 0);
            badRequest.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);

            ctx.writeAndFlush(badRequest).addListener(ChannelFutureListener.CLOSE);
            return;
        }

        var location = targetOrigin + uri;

        log.info("HTTP->HTTPS REDIRECT: {} {} -> {} (308)", req.method(), uri, location);

        var response = new DefaultFullHttpResponse(
                req.protocolVersion(),
                HttpResponseStatus.PERMANENT_REDIRECT,
                Unpooled.EMPTY_BUFFER);

        response.headers().set(HttpHeaderNames.LOCATION, location);
        response.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, 0);

        if (HttpUtil.isKeepAlive(req)) {
            ctx.writeAndFlush(response);
        }
        else {
            response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
            ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
        }
    }

    static boolean isSafeOriginFormUri(String uri) {

        if (uri == null || uri.isEmpty())
            return false;

        if (!uri.startsWith("/") || uri.startsWith("//"))
            return false;

        for (var i = 0; i < uri.length(); i++) {
            var ch = uri.charAt(i);
            if (ch == '\r' || ch == '\n')
                return false;
        }

        return true;
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.warn("Error on HTTP->HTTPS redirect connection: {}", cause.getMessage());
        ctx.close();
    }
}
