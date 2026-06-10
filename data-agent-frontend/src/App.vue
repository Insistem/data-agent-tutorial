<script setup lang="ts">
// @a2a-js/sdk 是 Google 官方的 A2A 协议前端 SDK
// ClientFactory 用于创建 A2A 客户端，Client 是客户端类型
import { Client, ClientFactory } from '@a2a-js/sdk/client'
import { type AgentCard } from '@a2a-js/sdk'
import { onMounted, reactive, ref, shallowRef } from 'vue'
import ToyHelloNode from '@/components/toy-hello-node.vue'
// api 是根据后端接口自动生成的请求工具（类似 axios 封装）
import { api } from '@/utils/api-instance.ts'

// 定义单个"步骤节点"的数据结构
// 相当于 Agent 执行过程中的一个中间输出单元
interface ToyStep {
  id: string
  name: string     // 节点名称，后端用来标识是哪个 Agent 节点，如 'TOY_HELLO_NODE'
  content: string  // 节点输出的文本内容（流式追加）
  status: 'pending' | 'success'  // pending=还在流式输出中，success=已完成
}

// A2A 客户端工厂，用于根据 AgentCard 创建对应的客户端实例
const factory = new ClientFactory()

// shallowRef：client 对象本身是响应式的，但不深度监听其内部属性（性能优化）
const client = shallowRef<Client | undefined>()

// 当前正在输出的步骤节点，reactive 使其所有字段都是响应式的
// 字段变化会自动触发 Vue 重新渲染界面
const currentStep = reactive<ToyStep>({ content: '', id: '', name: '', status: 'pending' })

// 用户输入框的内容，ref 包裹基本类型使其响应式
const userInput = ref('')

// 用户按回车发送消息时触发
const handleSend = async () => {
  if (!client.value) return

  // 调用 A2A SDK 的流式发送方法，内部会：
  // 1. 构造 JSON-RPC 请求体（method: "message/stream"）
  // 2. POST 到后端 /a2a/jsonrpc 接口
  // 3. 返回一个 AsyncIterator，用于逐条消费 SSE 事件
  const stream = client.value.sendMessageStream({
    message: {
      messageId: crypto.randomUUID(), // 每条消息生成唯一 ID
      role: 'user',
      kind: 'message',
      parts: [{ kind: 'text', text: userInput.value }], // 用户输入的文本
    },
  })

  // for await 逐条消费后端通过 SSE 推送过来的事件
  // 每次后端 taskUpdater.addArtifact() 或 taskUpdater.complete() 都会触发一条事件
  for await (const event of stream) {
    console.log(event)

    // artifact-update：后端产出了新的内容片段（相当于 AI 输出了一段文字）
    if (event.kind === 'artifact-update') {
      const artifact = event.artifact
      // 只处理名称为 'TOY_HELLO_NODE' 的节点，忽略其他节点的输出
      if (artifact.name !== 'TOY_HELLO_NODE') continue
      const textPart = artifact.parts.find((p) => p.kind === 'text')
      if (textPart) {
        currentStep.name = artifact.name
        currentStep.content += textPart.text  // 追加文本（流式效果的核心：+=）
        currentStep.status = 'pending'         // 还没结束，保持 pending 状态
      }
    }

    // status-update + completed：后端调用了 taskUpdater.complete()，任务全部完成
    if (event.kind === 'status-update' && event.status.state === 'completed') {
      currentStep.status = 'success'  // 更新为成功状态，界面显示完成
    }
  }
}

// 页面挂载时初始化 A2A 客户端
onMounted(async () => {
  // 第一步：GET /.well-known/agent-card.json，拿到后端的"服务说明书"
  // AgentCard 里包含了后端接口地址、支持的能力（streaming/pushNotifications等）
  // 第二步：factory 根据 AgentCard 自动配置好客户端（接口地址、协议版本等）
  client.value = await factory.createFromAgentCard(
    (await api.a2acontroller.agentJson()) as AgentCard,
  )
})
</script>

<template>
  <div>
    <!-- 只有当 currentStep.name 匹配时才渲染该节点组件 -->
    <!-- :content 和 :status 是响应式绑定，后端每推一条 SSE 事件，这里就自动更新 -->
    <toy-hello-node
      v-if="currentStep.name === 'TOY_HELLO_NODE'"
      :content="currentStep.content"
      :status="currentStep.status"
    />
    <!-- 用户输入框，按回车触发 handleSend -->
    <el-input placeholder="请输入内容" v-model="userInput" @keydown.enter="handleSend"></el-input>
  </div>
</template>

<style scoped></style>
