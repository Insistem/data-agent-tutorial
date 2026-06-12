package io.github.qifan777.server.a2a

import com.fasterxml.jackson.core.JsonParseException
import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.core.io.JsonEOFException
import io.a2a.common.A2AHeaders
import io.a2a.server.ServerCallContext
import io.a2a.server.auth.UnauthenticatedUser
import io.a2a.server.extensions.A2AExtensions
import io.a2a.spec.*
import io.a2a.transport.jsonrpc.handler.JSONRPCHandler
import io.a2a.util.Utils
import io.github.oshai.kotlinlogging.KotlinLogging
import jakarta.annotation.PostConstruct
import jakarta.servlet.http.HttpServletRequest
import org.babyfish.jimmer.client.ApiIgnore
import org.babyfish.jimmer.jackson.v2.ImmutableModuleV2
import org.reactivestreams.FlowAdapters
import org.springframework.http.MediaType
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter
import reactor.core.publisher.Flux
import java.util.concurrent.Flow

private val log = KotlinLogging.logger {}

// @RestController：声明这是一个 HTTP 接口类，Spring 会自动扫描并注册
// 构造函数参数由 Spring 自动注入（依赖注入）：
//   - request：当前 HTTP 请求对象，用于读取请求头
//   - jsonRpcHandler：A2A 协议的核心处理器，在 A2AConfiguration 中以 @Bean 注册
@RestController
class A2AController(
    private val request: HttpServletRequest,
//    这里的意思是：我需要一个JSONRPCHandler类型的对象。Spring 自动把上面创建好的实例塞进来
    private val jsonRpcHandler: JSONRPCHandler,
) {
    companion object {
        // 存储在 context.state 中的 key，用于在调用链中传递方法名和请求头
        private const val METHOD_NAME_KEY = "methodName"
        private const val HEADERS_KEY = "headers"
    }

    // @PostConstruct：Bean 初始化完成后执行一次
    // 注册 Jimmer 的 Jackson 模块，使 ObjectMapper 能正确序列化/反序列化 Jimmer 实体对象
    @PostConstruct
    fun init() {
        Utils.OBJECT_MAPPER.registerModule(ImmutableModuleV2())
    }

    // A2A 协议规范：Agent 必须在固定路径暴露自己的"服务说明书"（AgentCard）
    // 前端启动时会先 GET 这个接口，拿到接口地址、支持能力等信息，再初始化 A2A 客户端
    @GetMapping(value = ["/.well-known/agent-card.json"], produces = [MediaType.APPLICATION_JSON_VALUE])
    fun agentJson(): AgentCard {
        return jsonRpcHandler.agentCard
    }

    // @ApiIgnore：告诉 Jimmer 的 API 生成工具忽略这个接口（因为它是 A2A 协议专用，不走普通 REST 风格）
    // produces 声明同时支持 SSE 流式（text/event-stream）和普通 JSON 两种响应格式
    @ApiIgnore
    @PostMapping(
        value = ["/a2a/jsonrpc"],
        produces = [MediaType.TEXT_EVENT_STREAM_VALUE, MediaType.APPLICATION_JSON_VALUE]
    )
    fun handleRequest(@RequestBody body: String): Any {
        var streaming = false
        // 创建本次请求的上下文（包含用户身份、请求头、扩展信息）
        val context = createCallContext()
        var nonStreamingResponse: JSONRPCResponse<*>? = null
        var streamingResponse: Flux<out JSONRPCResponse<*>>? = null
        var error: JSONRPCErrorResponse? = null

        try {
            // 将请求体解析为 JSON 树，先读取 method 字段判断请求类型
            val node = Utils.OBJECT_MAPPER.readTree(body)
            val method = node?.get("method")

            // 判断是否为流式请求：
            // - message/stream：前端调用 sendMessageStream() 时发送
            // - tasks/resubscribe：重新订阅已有任务的事件流
            streaming = method != null && (
                    SendStreamingMessageRequest.METHOD == method.asText() ||
                            TaskResubscriptionRequest.METHOD == method.asText()
                    )

            // 把方法名存入 context，方便后续处理链使用
            val methodName = if (method != null && method.isTextual) method.asText() else null
            if (methodName != null) {
                context.state[METHOD_NAME_KEY] = methodName
            }

            if (streaming) {
                // 流式请求：反序列化为 StreamingJSONRPCRequest 并交给流式处理方法
                val request = Utils.OBJECT_MAPPER.treeToValue(node, StreamingJSONRPCRequest::class.java)
                streamingResponse = processStreamingRequest(request, context)
            } else {
                // 非流式请求：反序列化为 NonStreamingJSONRPCRequest 并同步处理
                val request = Utils.OBJECT_MAPPER.treeToValue(node, NonStreamingJSONRPCRequest::class.java)
                nonStreamingResponse = processNonStreamingRequest(request, context)
            }
        } catch (e: JsonProcessingException) {
            // JSON 解析失败（格式错误、字段缺失等），转换为标准 JSON-RPC 错误格式
            error = handleError(e)
        } catch (t: Throwable) {
            // 其他未知异常，包装为内部错误返回
            error = JSONRPCErrorResponse(InternalError(t.message))
        }

        // 有错误则直接返回 JSON 格式的错误响应
        if (error != null) {
            return ResponseEntity.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .body(Utils.toJsonString(error))
        }

        if (streaming) {
            // SseEmitter：Spring 的 SSE 推送工具，0L 表示不设超时（保持长连接直到完成）
            // 相当于前端的 EventSource 或 ReadableStream 的服务端对应物
            val emitter = SseEmitter(0L)
            val flux = streamingResponse ?: Flux.just(JSONRPCErrorResponse(InternalError("Streaming response is null")))

            // 订阅 Flux 数据流，每产生一条数据就立即通过 SSE 推给前端
            flux.subscribe(
                { response ->
                    // onNext：每次 ToyAgentExecutor 调用 taskUpdater.addArtifact() 触发
                    // 将响应序列化为 JSON 字符串，通过 SSE 推送给前端
                    try {
                        emitter.send(SseEmitter.event().data(Utils.toJsonString(response)))
                    } catch (e: Exception) {
                        emitter.completeWithError(e)
                    }
                },
                { e ->
                    // onError：流处理过程中发生异常，通知前端连接出错
                    log.error(e) { "SSE transport failed" }
                    emitter.completeWithError(e)
                },
                // onComplete：ToyAgentExecutor 调用 taskUpdater.complete() 后触发
                // 关闭 SSE 连接，前端 for await 循环结束
                { emitter.complete() }
            )
            // 返回 emitter，Spring 会保持 HTTP 连接开启，持续向前端推送事件
            return emitter
        }

        // 非流式请求：直接返回完整的 JSON 响应
        return ResponseEntity.ok()
            .contentType(MediaType.APPLICATION_JSON)
            .body(Utils.toJsonString(nonStreamingResponse))
    }

    // 将 Jackson 的 JSON 解析异常转换为 A2A 协议规范的错误响应格式
    private fun handleError(exception: JsonProcessingException): JSONRPCErrorResponse {
        var id: Any? = null
        val jsonRpcError: JSONRPCError = when {
            exception.cause is JsonParseException -> JSONParseError()           // JSON 语法错误
            exception is JsonEOFException -> JSONParseError(exception.message)  // JSON 不完整
            exception is MethodNotFoundJsonMappingException -> {
                id = exception.id
                MethodNotFoundError()   // 调用了不存在的方法
            }
            exception is InvalidParamsJsonMappingException -> {
                id = exception.id
                InvalidParamsError()    // 参数格式不对
            }
            exception is IdJsonMappingException -> {
                id = exception.id
                InvalidRequestError()   // 请求 ID 异常
            }
            else -> InvalidRequestError()
        }
        return JSONRPCErrorResponse(id, jsonRpcError)
    }

    // 处理非流式请求：根据请求类型分发到 jsonRpcHandler 对应的方法
    // 相当于一个路由分发器（类似前端的 router.get/post）
    private fun processNonStreamingRequest(
        request: NonStreamingJSONRPCRequest<*>,
        context: ServerCallContext
    ): JSONRPCResponse<*> {
        return when (request) {
            is GetTaskRequest -> jsonRpcHandler.onGetTask(request, context)                                       // 查询任务状态
            is CancelTaskRequest -> jsonRpcHandler.onCancelTask(request, context)                                 // 取消任务
            is SetTaskPushNotificationConfigRequest -> jsonRpcHandler.setPushNotificationConfig(request, context) // 设置推送通知配置
            is GetTaskPushNotificationConfigRequest -> jsonRpcHandler.getPushNotificationConfig(request, context) // 获取推送通知配置
            is SendMessageRequest -> jsonRpcHandler.onMessageSend(request, context)                               // 非流式发送消息
            is ListTaskPushNotificationConfigRequest -> jsonRpcHandler.listPushNotificationConfig(request, context)
            is DeleteTaskPushNotificationConfigRequest -> jsonRpcHandler.deletePushNotificationConfig(request, context)
            is GetAuthenticatedExtendedCardRequest -> jsonRpcHandler.onGetAuthenticatedExtendedCardRequest(
                request,
                context
            )
            else -> generateErrorResponse(request, UnsupportedOperationError())
        }
    }

    // 处理流式请求：返回 Flux 数据流
    // Flow.Publisher 是 Java 标准响应式流接口，Flux.from() 将其转换为 Reactor 的 Flux
    // 这样才能配合 SseEmitter 使用（Spring WebMVC 的 SSE 基于 Reactor）
    private fun processStreamingRequest(
        request: JSONRPCRequest<*>,
        context: ServerCallContext
    ): Flux<out JSONRPCResponse<*>> {
        val publisher: Flow.Publisher<out JSONRPCResponse<*>> = when (request) {
            // 流式发送消息：触发 ToyAgentExecutor.execute()，事件从 EventQueue 流出
            is SendStreamingMessageRequest -> jsonRpcHandler.onMessageSendStream(request, context)
            // 重新订阅：客户端断线重连时恢复接收已有任务的事件流
            is TaskResubscriptionRequest -> jsonRpcHandler.onResubscribeToTask(request, context)
            else -> return Flux.just(generateErrorResponse(request, UnsupportedOperationError()))
        }
        // FlowAdapters.toPublisher()：Java Flow API → Reactive Streams API 的适配器
        return Flux.from(FlowAdapters.toPublisher(publisher))
    }

    private fun generateErrorResponse(request: JSONRPCRequest<*>, error: JSONRPCError): JSONRPCResponse<*> {
        return JSONRPCErrorResponse(request.id, error)
    }

    // 构建本次请求的调用上下文，包含用户身份、请求头、A2A 扩展信息
    // context 会贯穿整个处理链传递给 AgentExecutor（ToyAgentExecutor）
    private fun createCallContext(): ServerCallContext {
        // 当前是未认证用户（示例项目没有实现鉴权）
        val user = UnauthenticatedUser.INSTANCE
        val state = mutableMapOf<String, Any>()
        val requestHeaders = mutableMapOf<String, String>()

        // 把所有 HTTP 请求头收集起来，存入 context.state
        request.headerNames.asIterator().forEach { name ->
            requestHeaders[name] = request.getHeader(name)
        }
        state[HEADERS_KEY] = requestHeaders

        // 读取 A2A 扩展头（X-A2A-Extensions），用于协商双方支持的额外能力
        val extensionHeaderValues = mutableListOf<String>()
        request.getHeaders(A2AHeaders.X_A2A_EXTENSIONS).asIterator().forEach {
            extensionHeaderValues.add(it)
        }
        val requestedExtensions = A2AExtensions.getRequestedExtensions(extensionHeaderValues)

        return ServerCallContext(user, state, requestedExtensions)
    }
}