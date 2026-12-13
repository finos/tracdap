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

import org.finos.tracdap.api.DownloadResponse;
import org.finos.tracdap.api.TracErrorDetails;
import org.finos.tracdap.common.exception.*;
import org.finos.tracdap.common.util.LoggingHelpers;
import org.finos.tracdap.gateway.proxy.grpc.GrpcUtils;
import org.finos.tracdap.gateway.proxy.http.Http2FlowControl;
import org.finos.tracdap.gateway.proxy.rest.translate.JsonResponseTranslator;

import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.Status;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.handler.codec.http.*;
import io.netty.handler.codec.http2.*;
import io.netty.util.ReferenceCountUtil;

import org.slf4j.Logger;

import javax.annotation.Nonnull;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;


public class RestApiProxy extends Http2ChannelDuplexHandler {

    private static final Set<String> FILTER_REQUEST_HEADERS = Set.of(
            Http2Headers.PseudoHeaderName.METHOD.value().toString(),
            Http2Headers.PseudoHeaderName.PATH.value().toString(),
            HttpHeaderNames.CONTENT_TYPE.toString(),
            HttpHeaderNames.CONTENT_LENGTH.toString(),
            HttpHeaderNames.CONTENT_ENCODING.toString(),
            HttpHeaderNames.ACCEPT.toString());

    private static final Set<String> FILTER_RESPONSE_HEADERS = Set.of(
            Http2Headers.PseudoHeaderName.STATUS.value().toString(),
            HttpHeaderNames.CONTENT_TYPE.toString(),
            HttpHeaderNames.CONTENT_LENGTH.toString(),
            HttpHeaderNames.CONTENT_ENCODING.toString());

    // Request bodies are held in memory and translated to a single gRPC message
    // The services accept messages up to 4 MiB (the grpc-java default), base64 content in JSON is a third larger
    private static final int MAX_REQUEST_SIZE = 8 * 1024 * 1024;

    private static final int MAX_DATA_FRAME_SIZE = Http2FlowControl.HTTP2_DEFAULT_MAX_FRAME_SIZE;

    private static final String ERROR_DETAILS_HEADER = "trac-error-details-bin";
    private static final String INTERNAL_ERROR_MESSAGE = "Internal server error";
    private static final JsonResponseTranslator ERROR_TRANSLATOR = new JsonResponseTranslator();

    private static final ThreadLocal<Logger> logMap = new ThreadLocal<>();
    private final Logger log = LoggingHelpers.threadLocalLogger(this, logMap);

    private final List<RestApiMethod> methods;
    private final Map<Http2FrameStream, RestApiCallState> callStateMap;


    public RestApiProxy(List<RestApiMethod> methods) {
        this.methods = methods;
        this.callStateMap = new HashMap<>();
    }

    @Override
    public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {

        try {

            // REST proxy layer expects all messages to be HTTP/2 frames
            if (!(msg instanceof Http2Frame))
                throw new EUnexpected();

            // Allow control messages to pass through the REST proxy
            if (!(msg instanceof Http2StreamFrame)) {
                ReferenceCountUtil.retain(msg);
                ctx.write(msg, promise);
                return;
            }

            var frame = (Http2StreamFrame) msg;
            var stream = frame.stream();

            if (!callStateMap.containsKey(stream)) {
                var newState = new RestApiCallState(ctx, stream);
                callStateMap.put(stream, newState);
            }

            var state = callStateMap.get(stream);

            if (frame instanceof Http2HeadersFrame) {

                var headersFrame = (Http2HeadersFrame) frame;
                state.requestHeaders.add(headersFrame.headers());

                if (headersFrame.isEndStream())
                    dispatchRequest(state, ctx, promise);
                else
                    promise.setSuccess();
            }
            else if (frame instanceof Http2DataFrame) {

                var dataFrame = (Http2DataFrame) frame;

                // Once a request is too large, the rest of its content is discarded
                if (!state.requestTooLarge && dataFrame.content() != null && dataFrame.content().readableBytes() > 0) {

                    ReferenceCountUtil.retain(dataFrame.content());
                    state.requestContent.addComponent(true, dataFrame.content());

                    if (state.requestContent.readableBytes() > MAX_REQUEST_SIZE) {
                        state.requestTooLarge = true;
                        state.requestContent.release();
                        state.requestContent = null;
                    }
                }

                if (dataFrame.isEndStream() && state.requestTooLarge)
                    rejectRequestTooLarge(state, ctx, promise);
                else if (dataFrame.isEndStream())
                    dispatchRequest(state, ctx, promise);
                else
                    promise.setSuccess();
            }
            else {

                log.warn("Unexpected request frame type {} will be dropped", frame.name());
                promise.setSuccess();
            }
        }
        finally {

            ReferenceCountUtil.release(msg);
        }
    }

    @Override
    public void channelRead(@Nonnull ChannelHandlerContext ctx, @Nonnull Object msg) throws Exception {

        try {

            // REST proxy layer expects all messages to be HTTP/2 frames
            if (!(msg instanceof Http2Frame))
                throw new EUnexpected();

            // Allow control messages to pass through the REST proxy
            if (!(msg instanceof Http2StreamFrame)) {
                ReferenceCountUtil.retain(msg);
                ctx.fireChannelRead(msg);
                return;
            }

            var frame = (Http2StreamFrame) msg;
            var stream = frame.stream();
            var state = callStateMap.get(stream);
            var unaryResponse = ! state.method.methodDescriptor.isServerStreaming();

            if (frame instanceof Http2HeadersFrame) {

                var grpcFrame = (Http2HeadersFrame) frame;
                var grpcHeaders = grpcFrame.headers();

                state.responseHeaders.add(grpcHeaders);

                if (unaryResponse) {
                    if (grpcFrame.isEndStream())
                        dispatchUnaryResponse(state, ctx);
                }
                else {
                    // Download endpoints need to wait for the first gRPC message before sending headers
                    if (!state.method.isDownload)
                        dispatchStreamHeaders(state, ctx, grpcFrame.isEndStream());
                    if (grpcFrame.isEndStream())
                        dispatchStreamComplete(state, ctx);
                }
            }
            else if (frame instanceof Http2DataFrame) {

                var grpcFrame = (Http2DataFrame) frame;

                if (grpcFrame.content() != null && grpcFrame.content().readableBytes() > 0) {
                    ReferenceCountUtil.retain(grpcFrame.content());
                    state.responseContent.addComponent(true, grpcFrame.content());
                }

                if (unaryResponse) {
                    if (grpcFrame.isEndStream())
                        dispatchUnaryResponse(state, ctx);
                }
                else {
                    dispatchStreamContent(state, ctx);
                    if (grpcFrame.isEndStream())
                        dispatchStreamComplete(state, ctx);
                }
            }
            else {

                log.warn("Unexpected response frame type {} will be dropped", frame.name());
            }
        }
        finally {

            ReferenceCountUtil.release(msg);
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {

        log.error("There was an error", cause);

        super.exceptionCaught(ctx, cause);
    }

    private void dispatchRequest(RestApiCallState state, ChannelHandlerContext ctx, ChannelPromise promise) {

        try {

            var httpMethod = state.requestHeaders.method().toString();
            var httpPath = URI.create(state.requestHeaders.path().toString());
            var restRequest = new RestApiRequest(httpMethod, httpPath);

            var method = lookupMethod(restRequest);

            if (method == null) {
                sendErrorResponse(state.stream, ctx, HttpResponseStatus.NOT_FOUND, Status.Code.NOT_FOUND, "REST API METHOD NOT FOUND");
                promise.setSuccess();
                return;
            }

            state.method = method;

            // TODO: This content type checking should happen in the router for grpc and rest routes

            try {
                checkRequestHeaders(state);
            }
            catch (EInputValidation e) {
                sendErrorResponse(state.stream, ctx, HttpResponseStatus.NOT_ACCEPTABLE, Status.Code.INVALID_ARGUMENT, e.getMessage());
                promise.setSuccess();
                return;
            }

            var restHeaders = state.requestHeaders;
            var grpcHeaders = translateRequestHeaders(restHeaders, state);

            var grpcMessage = state.method.hasBody
                    ? state.method.requestTranslator.translateRequest(restRequest, state.requestContent)
                    : state.method.requestTranslator.translateRequest(restRequest);

            var lpm = GrpcUtils.encodeLpm(grpcMessage, ctx.alloc());

            var headersFrame = new DefaultHttp2HeadersFrame(grpcHeaders).stream(state.stream);
            ctx.write(headersFrame);

            // Flow control only sends a data frame when the whole frame fits in the stream's window
            try {

                while (lpm.readableBytes() > MAX_DATA_FRAME_SIZE) {
                    var slice = lpm.readRetainedSlice(MAX_DATA_FRAME_SIZE);
                    ctx.write(new DefaultHttp2DataFrame(slice).stream(state.stream));
                }

                var lastSlice = lpm.readRetainedSlice(lpm.readableBytes());
                ctx.write(new DefaultHttp2DataFrame(lastSlice, true).stream(state.stream), promise);
            }
            finally {
                lpm.release();
            }
        }
        catch (EInputValidation error) {

            log.warn("Bad request in REST API: " + error.getMessage(), error);

            // Validation errors can occur in the request builder
            // These are from extracting fields from the URL, or translating JSON -> protobuf
            // In this case, send some helpful information back about what cause the failure

            var errorCode = HttpResponseStatus.BAD_REQUEST;
            var errorMessage = error.getLocalizedMessage();

            sendErrorResponse(state.stream, ctx, errorCode, Status.Code.INVALID_ARGUMENT, errorMessage);
            promise.setSuccess();
        }
        finally {

            if (state.requestContent != null) {
                state.requestContent.release();
                state.requestContent = null;
            }
        }
    }

    private void rejectRequestTooLarge(RestApiCallState state, ChannelHandlerContext ctx, ChannelPromise promise) {

        var errorCode = HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE;
        var errorMessage = String.format(
                "Request is too large for the REST API (the limit is %d MiB)",
                MAX_REQUEST_SIZE / (1024 * 1024));

        log.warn("Bad request in REST API: {}", errorMessage);

        sendErrorResponse(state.stream, ctx, errorCode, Status.Code.RESOURCE_EXHAUSTED, errorMessage);
        promise.setSuccess();

        state.responseContent.release();
        state.responseContent = null;
    }

    private void dispatchUnaryResponse(RestApiCallState state, ChannelHandlerContext ctx) {

        try {

            var grpcHeaders = state.responseHeaders;
            var restHeaders = translateResponseHeaders(grpcHeaders, state, /* streaming = */ false);
            var restStatus = HttpResponseStatus.parseLine(restHeaders.status());

            if (restStatus.code() != HttpResponseStatus.OK.code()) {
                dispatchErrorDetails(state.stream, ctx, restHeaders, buildErrorDetails(grpcHeaders, restStatus));
                return;
            }

            var grpcContentLength = grpcHeaders.getInt(HttpHeaderNames.CONTENT_LENGTH);

            if (grpcContentLength != null && state.responseContent.readableBytes() != grpcContentLength)
                throw new ENetworkHttp(HttpResponseStatus.BAD_GATEWAY.code(), "Garbled response form server");

            ByteBuf restResponse;

            if (state.responseContent.readableBytes() == 0) {
                restResponse = Unpooled.EMPTY_BUFFER;
            }
            else {
                var grpcMessage = state.method.responseTranslator.decodeLpm(state.responseContent);
                restResponse = state.method.responseTranslator.translateResponse(grpcMessage);
            }

            restHeaders.add(HttpHeaderNames.CONTENT_TYPE, "application/json; charset=UTF-8");
            restHeaders.add(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(restResponse.readableBytes()));

            var headersFrame = new DefaultHttp2HeadersFrame(restHeaders).stream(state.stream);
            var dataFrame = new DefaultHttp2DataFrame(restResponse, true).stream(state.stream);

            ctx.fireChannelRead(headersFrame);
            ctx.fireChannelRead(dataFrame);
        }
        catch (Exception error) {

            log.warn("Bad request in REST API: " + error.getMessage(), error);

            // A response that cannot be translated is an internal error, its description is masked

            var errorCode = HttpResponseStatus.INTERNAL_SERVER_ERROR;

            sendErrorResponse(state.stream, ctx, errorCode, Status.Code.INTERNAL, INTERNAL_ERROR_MESSAGE);
        }
        finally {

            if (state.responseContent != null) {
                state.responseContent.release();
                state.responseContent = null;
            }
        }
    }

    private void dispatchStreamHeaders(RestApiCallState state, ChannelHandlerContext ctx, boolean eos) {

        if (!state.responseHeadersSent) {

            var restHeaders = translateResponseHeaders(state.responseHeaders, state, true);
            var restFrame = new DefaultHttp2HeadersFrame(restHeaders, eos);
            ctx.fireChannelRead(restFrame);

            state.responseHeadersSent = true;
            state.responseHttpStatus = HttpResponseStatus.parseLine(restHeaders.status());
        }
    }

    private void dispatchDownloadStreamHeaders(RestApiCallState state, ChannelHandlerContext ctx, DownloadResponse downloadResponse) {

        if (!state.responseHeadersSent) {

            var restHeaders = translateResponseHeaders(state.responseHeaders, state, true);

            if (downloadResponse.hasContentType())
                restHeaders.add(HttpHeaderNames.CONTENT_TYPE, downloadResponse.getContentType());

            if (downloadResponse.hasContentLength())
                restHeaders.addLong(HttpHeaderNames.CONTENT_LENGTH, downloadResponse.getContentLength());

            var restFrame = new DefaultHttp2HeadersFrame(restHeaders);
            ctx.fireChannelRead(restFrame);

            state.responseHeadersSent = true;
            state.responseHttpStatus = HttpResponseStatus.parseLine(restHeaders.status());
        }
    }

    private void dispatchStreamContent(RestApiCallState state, ChannelHandlerContext ctx) {

        try {
            while (GrpcUtils.canDecodeLpm(state.responseContent)) {

                var translator = state.method.responseTranslator;
                var msg = translator.decodeLpm(state.responseContent);

                // This is some TRAC magic to set the correct content headers for REST-ful data download streams
                // It is not possible to define this behavior using the HTTP options in the proto file
                if (!state.responseHeadersSent && msg instanceof DownloadResponse)
                    dispatchDownloadStreamHeaders(state, ctx, (DownloadResponse) msg);

                var httpContent = translator.translateResponse(msg);
                var dataFrame = new DefaultHttp2DataFrame(httpContent).stream(state.stream);
                ctx.fireChannelRead(dataFrame);
            }
        }
        finally {
            state.responseContent.discardReadComponents();
        }
    }

    private void dispatchStreamComplete(RestApiCallState state, ChannelHandlerContext ctx) {

        if (!state.responseHeadersSent) {

            // A stream that fails before sending headers gets the same error reply as a unary call

            var restHeaders = translateResponseHeaders(state.responseHeaders, state, true);
            var restStatus = HttpResponseStatus.parseLine(restHeaders.status());

            if (restStatus.code() != HttpResponseStatus.OK.code()) {
                dispatchErrorDetails(state.stream, ctx, restHeaders, buildErrorDetails(state.responseHeaders, restStatus));
                return;
            }

            dispatchStreamHeaders(state, ctx, true);
        }

        // It is possible the stream failed after sending an initial 200 OK HTTP HEADERS frame
        // In this case, fire an exception to try and cause an unclean shutdown of the channel
        // Otherwise, send an empty EOS data frame
        // Sending trailers is not compatible with HTTP/1 clients

        var translator = state.method.responseTranslator;

        var finalGrpcStatus = state.responseHeaders.getInt("grpc-status", Status.Code.UNKNOWN.value());
        var finalGrpcCode = Status.fromCodeValue(finalGrpcStatus).getCode();
        var finalHttpStatus = translator.translateGrpcErrorCode(finalGrpcCode);

        if (state.responseHttpStatus.equals(HttpResponseStatus.OK) && !finalHttpStatus.equals(HttpResponseStatus.OK)) {
            var error = new ETracInternal("Download stream failed with error code " + finalGrpcCode.name());
            ctx.fireExceptionCaught(error);
        }
        else {
            ctx.fireChannelRead(new DefaultHttp2DataFrame(true));
        }
    }

    private RestApiMethod lookupMethod(RestApiRequest restRequest) {

        for (var method: this.methods) {
            if (method.requestMatcher.matches(restRequest))
                return method;
        }

        return null;
    }

    private Http2Headers translateRequestHeaders(Http2Headers restHeaders, RestApiCallState state) {

        var grpcHeaders = new DefaultHttp2Headers();

        // Bring across all response headers that do not have special handling

        for (var header : restHeaders) {
            if (!FILTER_REQUEST_HEADERS.contains(header.getKey().toString()))
                grpcHeaders.add(header.getKey(), header.getValue());
        }

        // gRPC method

        var grpcMethod = state.method.methodDescriptor;
        var httpPath = String.format("/%s/%s", grpcMethod.getService().getFullName(), grpcMethod.getName());

        grpcHeaders.method(HttpMethod.POST.asciiName());
        grpcHeaders.path(httpPath);
        grpcHeaders.add(HttpHeaderNames.TE, "trailers");

        // Content headers

        grpcHeaders.add(HttpHeaderNames.CONTENT_TYPE, "application/grpc+proto");
        grpcHeaders.add(HttpHeaderNames.ACCEPT, "application/grpc+proto");

        return grpcHeaders;
    }

    private Http2Headers translateResponseHeaders(Http2Headers grpcHeaders, RestApiCallState state, boolean streaming) {

        var restHeaders = new DefaultHttp2Headers();

        // Bring across all response headers that do not have special handling

        for (var header : grpcHeaders) {
            if (!FILTER_RESPONSE_HEADERS.contains(header.getKey().toString()))
                restHeaders.add(header.getKey(), header.getValue());
        }

        // Figure out the right HTTP response code

        var httpStatus = HttpResponseStatus.parseLine(grpcHeaders.status());
        var grpcStatus = grpcHeaders.getInt("grpc-status");
        var grpcMessage = grpcHeaders.get("grpc-message");

        // If the request fails at the HTTP level, the HTTP error is the response code
        if (httpStatus.code() != HttpResponseStatus.OK.code()) {
            restHeaders.status(httpStatus.toString());
        }
        // If gRPC status code is available, translate that
        else if (grpcStatus != null) {
            var grpcStatusCode = Status.fromCodeValue(grpcStatus).getCode();
            var restStatusCode = state.method.responseTranslator.translateGrpcErrorCode(grpcStatusCode);
            var restMessage = grpcMessage != null ? grpcMessage.toString() : restStatusCode.reasonPhrase();
            var restStatus = new HttpResponseStatus(restStatusCode.code(), restMessage);
            restHeaders.status(restStatus.toString());
        }
        // For streaming responses gRPC status is not known until the stream completes
        // Unless there is an early error we have to send OK to start sending content
        else if (streaming) {
            restHeaders.status(HttpResponseStatus.OK.toString());
        }
        // Otherwise if the status is not known that is an error
        else {
            var restStatusCode = HttpResponseStatus.BAD_REQUEST;
            var restStatus = new HttpResponseStatus(restStatusCode.code(), "RESPONSE STATUS UNKNOWN");
            restHeaders.status(restStatus.toString());
        }

        return restHeaders;
    }


    private void checkRequestHeaders(RestApiCallState state) {

        var restHeaders = state.requestHeaders;

        // POST methods have a JSON payload for the encoded gRPC request type
        // GET methods do not have a body, the request is entirely built from the URL

        if (state.method.hasBody) {

            if (!restHeaders.contains(HttpHeaderNames.CONTENT_TYPE))
                throw new EInputValidation("Missing required HTTP header [" + HttpHeaderNames.CONTENT_TYPE + "]");

            var contentTypeHeader = restHeaders.get(HttpHeaderNames.CONTENT_TYPE).toString().split(";")[0];

            if (!contentTypeHeader.equals("application/json"))
                throw new EInputValidation("Invalid [content-type] header (expected application/json for REST calls)");
        }
        else {

            if (restHeaders.contains(HttpHeaderNames.CONTENT_TYPE))
                throw new EInputValidation("Unexpected HTTP header [" + HttpHeaderNames.CONTENT_TYPE + "]");
        }

        // Unary methods return a JSON encoding of the gRPC response type
        // Server streaming methods are for downloads and must accept whatever type the server sends
        // E.g. downloading a file, the response content type will depend on the type of the file

        if (!state.method.methodDescriptor.isServerStreaming()) {

            if (!restHeaders.contains(HttpHeaderNames.ACCEPT))
                throw new EInputValidation("Missing required HTTP header [" + HttpHeaderNames.ACCEPT + "]");

            var acceptHeader = restHeaders.get(HttpHeaderNames.ACCEPT).toString().split(";")[0];

            if (!acceptHeader.equals("application/json"))
                throw new EInputValidation("Invalid [accept] header (expected application/json for REST calls)");
        }
//        else {
//
//            if (restHeaders.contains(HttpHeaderNames.ACCEPT))
//                throw new EInputValidation("Unexpected HTTP header [" + HttpHeaderNames.ACCEPT + "]");
//        }
    }

    // An error response answers the request in the gateway, so its write succeeds
    // A failed write tells the router nothing was sent, and the router then sends its own error response

    private void sendErrorResponse(
            Http2FrameStream stream, ChannelHandlerContext ctx,
            HttpResponseStatus errorStatus, Status.Code errorCode, String errorMessage) {

        var headers = new DefaultHttp2Headers();
        headers.status(errorStatus.toString());

        var details = TracErrorDetails.newBuilder()
                .setCode(errorCode.value())
                .setMessage(errorMessage != null ? errorMessage : errorStatus.reasonPhrase())
                .build();

        dispatchErrorDetails(stream, ctx, headers, details);
        ctx.fireChannelReadComplete();
    }

    // Every REST error reply has a JSON TracErrorDetails as its body, the same details gRPC clients get

    private void dispatchErrorDetails(
            Http2FrameStream stream, ChannelHandlerContext ctx,
            Http2Headers restHeaders, TracErrorDetails details) {

        var content = ERROR_TRANSLATOR.translate(details);

        restHeaders.set(HttpHeaderNames.CONTENT_TYPE, "application/json; charset=UTF-8");
        restHeaders.setInt(HttpHeaderNames.CONTENT_LENGTH, content.readableBytes());

        var headersFrame = new DefaultHttp2HeadersFrame(restHeaders, false).stream(stream);
        var dataFrame = new DefaultHttp2DataFrame(content, true).stream(stream);

        ctx.fireChannelRead(headersFrame);
        ctx.fireChannelRead(dataFrame);
    }

    private TracErrorDetails buildErrorDetails(Http2Headers grpcHeaders, HttpResponseStatus restStatus) {

        var detailsHeader = grpcHeaders.get(ERROR_DETAILS_HEADER);

        if (detailsHeader != null) {
            try {
                var detailsBytes = Base64.getDecoder().decode(detailsHeader.toString());
                return TracErrorDetails.parseFrom(detailsBytes);
            }
            catch (IllegalArgumentException | InvalidProtocolBufferException e) {
                log.warn("Error details in the [{}] header could not be decoded: {}", ERROR_DETAILS_HEADER, e.getMessage());
            }
        }

        // Errors raised by gRPC itself have a status and message, but no details

        var grpcStatus = grpcHeaders.getInt("grpc-status");
        var grpcMessage = grpcHeaders.get("grpc-message");

        var errorCode = grpcStatus != null ? grpcStatus : Status.Code.UNKNOWN.value();
        var errorMessage = grpcStatus != null && grpcMessage != null
                ? decodeGrpcMessage(grpcMessage)
                : restStatus.reasonPhrase();

        return TracErrorDetails.newBuilder()
                .setCode(errorCode)
                .setMessage(errorMessage)
                .build();
    }

    // The grpc-message header is percent-encoded UTF-8

    static String decodeGrpcMessage(CharSequence grpcMessage) {

        var message = grpcMessage.toString();
        var decoded = new ByteArrayOutputStream(message.length());

        for (var i = 0; i < message.length(); i++) {

            var ch = message.charAt(i);

            if (ch == '%' && i + 2 < message.length()) {

                var high = Character.digit(message.charAt(i + 1), 16);
                var low = Character.digit(message.charAt(i + 2), 16);

                if (high >= 0 && low >= 0) {
                    decoded.write(high * 16 + low);
                    i += 2;
                    continue;
                }
            }

            decoded.write(ch);
        }

        return decoded.toString(StandardCharsets.UTF_8);
    }

    private static class RestApiCallState {

        Http2FrameStream stream;

        RestApiMethod method;

        Http2Headers requestHeaders;
        CompositeByteBuf requestContent;
        boolean requestTooLarge;
        Http2Headers responseHeaders;
        CompositeByteBuf responseContent;

        boolean responseHeadersSent;
        HttpResponseStatus responseHttpStatus;

        RestApiCallState(ChannelHandlerContext ctx, Http2FrameStream stream) {

            this.stream = stream;

            this.requestHeaders = new DefaultHttp2Headers();
            this.requestContent = ctx.alloc().compositeBuffer();
            this.responseHeaders = new DefaultHttp2Headers();
            this.responseContent = ctx.alloc().compositeBuffer();
        }
    }
}
