# Chapter 8: 在线特征获取 (Fetcher)


在上一章 [聚合逻辑 (Aggregator)](07_聚合逻辑__aggregator__.md) 中，我们深入了 Chronon 的计算核心，理解了正是那套统一的聚合逻辑保证了离线和在线特征计算的完全一致。至此，我们的特征数据，无论是通过 Spark 批处理计算的历史数据，还是通过 Flink 流式计算的实时更新，都已经准备就绪，并安全地存放在了离线 Hive 表和在线键值（KV）存储中。

我们的“特征盛宴”已经烹饪完毕，并且摆上了餐台。现在，只剩下最后一步，也是最关键的一步：当一位“顾客”（在线模型推理服务）急需一道菜（特征）时，我们如何能以最快的速度、最优雅的方式将它送到顾客面前？

这就是本章的主角——**在线特征获取 (Fetcher)** 的使命。它是 Chronon 整个体系中负责“上菜”的服务员，是连接特征与应用的“最后一公里”。

### 核心问题：在线应用如何实时获取特征？

想象一下，我们为电商平台训练好的推荐模型已经成功部署上线。当一个用户（比如 `user_1001`）打开 App 首页时，推荐服务需要在几十毫秒内做出决策，向他展示最可能感兴趣的商品。为了做出这个决策，模型需要立刻获取关于 `user_1001` 的最新特征向量，例如：
*   他最近7天的消费总额是多少？
*   他最近一次购买是在什么时候？
*   他的会员等级是什么？

这些特征的值，一部分由批处理作业每天更新，另一部分由流式作业实时更新，它们都存储在一个高性能的在线 KV 存储（如 Redis 或 Cassandra）中。推荐服务不可能直接去连接这个 KV 存储并自己拼装这些特征，那样会非常复杂且难以维护。

我们需要一个专门的“前台服务员”。推荐服务只需要告诉这个服务员：“我需要 `user_1001` 的推荐特征”，服务员就能立即从后厨的各个角落（KV 存储）取来所有需要的半成品（来自不同 `GroupBy` 的特征），迅速组合成一个完整的特征向量，然后递交给推荐服务。

这个高效、专业的“前台服务员”，就是 Chronon Fetcher。

### 分解概念：Fetcher 是一个独立的微服务

Fetcher 是 Chronon 的“在线服务前台”，它被设计成一个独立的、可部署的 HTTP 微服务。这意味着你可以将它部署在你的生产环境中，与你的其他在线服务（如模型推理服务、风控引擎等）并排运行。

它的核心职责是：
1.  **暴露 API 接口**：提供简单、标准的 HTTP 端点，供其他服务调用。
2.  **解析请求**：理解调用方想要哪个 [特征集组合 (Join)](03_特征集_组合__join__.md) 以及查询的键是什么。
3.  **高效查询**：在后台与 KV 存储进行高速通信，获取所有相关的特征值。
4.  **组合与计算**：将从 KV 存储中获取的特征值在内存中进行组合，并执行在线派生（Derivation）计算。
5.  **返回结果**：将最终的特征向量打包成 JSON 格式，通过 HTTP 响应返回给调用方。

#### 如何使用？

与 Fetcher 交互非常简单，就像调用任何一个标准的 REST API 一样。你的应用程序只需要向 Fetcher 服务发送一个 HTTP POST 请求。

**1. 请求 (Request)**

请求的主体是一个 JSON 数组，其中包含了你想要查询的实体键。例如，要获取 `recommendation_feature_join` 中 `user_id` 为 `1001` 的特征：

```bash
# 使用 curl 命令模拟一个 API 调用
curl -X POST 'http://<fetcher-host>:9000/v1/fetch/join/my_team.recommendation_feature_join.v1' \
-H 'Content-Type: application/json' \
-d '[{"user_id": "1001"}]'
```
这个命令非常清晰：
- `POST /v1/fetch/join/...`: 我们请求获取一个 `Join` 的特征。
- `my_team.recommendation_feature_join.v1`: 这是我们在 [配置编译](04_配置编译_.md) 后生成的 `Join` 的唯一名称。
- `-d '[{"user_id": "1001"}]'`: 这是我们的查询条件，我们想找 `user_id` 是 `1001` 的特征。

**2. 响应 (Response)**

如果一切顺利，Fetcher 会返回一个 JSON 响应，其中包含了查询的结果：

```json
{
  "results": [
    {
      "status": "Success",
      "entityKeys": {
        "user_id": "1001"
      },
      "features": {
        "user_purchase_features_purchase_value_sum_7d": 120.50,
        "user_purchase_features_item_id_count": 15,
        "user_profile_features_city": "北京"
        // ... 其他所有特征
      }
    }
  ]
}
```
这个响应结构同样非常直观。你的应用程序可以轻松地解析这个 JSON，拿到 `features` 对象，然后将其输入模型进行推理。

### 工作原理：Fetcher 的一次服务之旅

当你发送那个 `curl` 请求时，Fetcher 服务内部发生了一系列闪电般的操作，以确保在极低的延迟内返回结果。

**第一步：从接收请求到查询 KV 存储**

整个过程可以用一个简单的时序图来表示：

```mermaid
sequenceDiagram
    participant Client as 客户端应用
    participant Fetcher as Fetcher 服务
    participant Metadata as 元数据存储
    participant KVStore as 在线 KV 存储

    Client->>Fetcher: POST /v1/fetch/join/rec_join (user_id=1001)
    Fetcher->>Metadata: 1. 获取 `rec_join` 的编译配置
    Metadata-->>Fetcher: 2. 返回 Join 配置 (需要 GroupBy A 和 B)
    Fetcher->>KVStore: 3. (并行) 为 GroupBy A 查询 key='1001'
    Fetcher->>KVStore: 4. (并行) 为 GroupBy B 查询 key='1001'
    KVStore-->>Fetcher: 5. 返回 GroupBy A 的特征值
    KVStore-->>Fetcher: 6. 返回 GroupBy B 的特征值
    Fetcher->>Fetcher: 7. 在内存中组合特征，执行派生
    Fetcher-->>Client: 8. 返回最终的 JSON 响应
```
这个流程的核心在于**并行化**和**内存计算**。Fetcher 会并行地向 KV 存储发起所有需要的查询，并且所有的组合和计算都在内存中完成，从而最大限度地减少了 I/O 等待时间。

**第二步：深入代码**

Fetcher 的核心逻辑主要由 Java 和 Scala 编写，并利用了高性能的异步网络框架 Vert.x。

1.  **服务入口：`FetcherVerticle.java`**

    服务的“大门”是 `service/src/main/java/ai/chronon/service/FetcherVerticle.java`。这个类使用 Vert.x 框架来启动一个 HTTP 服务器，并定义了所有的 API 路由，比如我们刚刚用到的 `/v1/fetch/join/:name`。

    ```java
    // 文件: service/src/main/java/ai/chronon/service/FetcherVerticle.java
    
    // ...
    // 设置处理 /v1/fetch/* 路径的子路由
    router.route("/v1/fetch/*").subRouter(FetchRouter.createFetchRoutes(vertx, fetcher));
    // ...
    
    // 启动 HTTP 服务器并监听端口
    server = vertx.createHttpServer(httpOptions);
    server.requestHandler(router).listen(port);
    ```
    这段代码负责网络层面的所有事情，并将具体的业务逻辑处理委托给 `FetchRouter`。

2.  **Java 适配层：`JavaFetcher.java`**

    `online/src/main/java/ai/chronon/online/JavaFetcher.java` 是一个适配层，它将 Java 世界的异步编程模型（`CompletableFuture`）与底层 Scala 的 `Future` 连接起来，并负责将请求和响应在两种语言的对象之间进行转换。

    ```java
    // 文件: online/src/main/java/ai/chronon/online/JavaFetcher.java

    public CompletableFuture<List<JavaResponse>> fetchJoin(List<JavaRequest> requests) {
        // ...
        // 将 Java 请求列表转换为 Scala 请求列表
        Seq<Fetcher.Request> scalaRequests = convertJavaRequestList(requests, false, startTs);
        
        // 调用底层的 Scala fetcher
        Future<FetcherResponseWithTs<Fetcher.Response>> scalaResponses = 
            this.fetcher.withTs(this.fetcher.fetchJoin(scalaRequests, Option.empty()));
        
        // 将 Scala 的 Future 结果转换为 Java 的 CompletableFuture
        return convertResponsesWithTs(scalaResponses, false, startTs);
    }
    ```

3.  **核心逻辑：`Fetcher.scala`**

    真正的核心业务逻辑位于 `online/src/main/scala/ai/chronon/online/fetcher/Fetcher.scala`。这个 Scala 类负责协调整个在线获取过程。它的 `fetchJoin` 方法是关键。

    ```scala
    // 文件: online/src/main/scala/ai/chronon/online/fetcher/Fetcher.scala
    
    def fetchJoin(requests: Seq[Request], ...): Future[Seq[Response]] = {
        // ...
        // 第一步：获取所有 JoinPart (GroupBy) 的特征
        val internalResponsesF = joinPartFetcher.fetchJoins(requests, joinConf)
        
        // (如果配置了外部源，则会并行获取)
        val externalResponsesF = fetchExternal(requests)

        // 第二步：组合结果
        internalResponsesF.zip(externalResponsesF).map { case (internalResponses, externalResponses) =>
            // ... (省略组合逻辑)
            
            // 第三步：应用在线派生逻辑
            applyDerivations(ts, internalResponse.request, baseMap)
        }
    }
    ```
    这个方法清晰地展示了上面流程图中的逻辑：首先通过 `joinPartFetcher` 获取所有基础特征，然后组合它们，最后调用 `applyDerivations` 执行在线计算。`joinPartFetcher` 则会进一步将请求分解，并行地从 KV 存储中拉取每个 `GroupBy` 的数据。

通过这样一套精心设计、层层递进的架构，Chronon Fetcher 实现了一个高性能、高可用的在线特征服务，为你的实时应用提供了坚实的数据基础。

### 总结与展望

在这一章，我们学习了 Chronon 体系的最后一块拼图——**在线特征获取 (Fetcher)**。

*   我们了解到，Fetcher 是一个独立的、可部署的**微服务**，它为在线应用提供低延迟的特征获取 API。
*   我们学会了如何通过简单的 **HTTP POST 请求**来调用 Fetcher 服务，并理解了它返回的 JSON 响应格式。
*   我们深入了 Fetcher 的内部工作原理，明白了它是如何通过**并行查询 KV 存储**和**内存计算**来保证极高的性能的。

至此，恭喜你！你已经完成了 Chronon 特征工程端到端的完整旅程。让我们回顾一下走过的路：

1.  我们从 [数据源定义 (Source & Query)](01_数据源定义__source___query__.md) 开始，学会了如何准备“食材”。
2.  接着在 [特征定义 (GroupBy)](02_特征定义__groupby__.md) 中，我们学会了如何制作独立的“菜肴”。
3.  然后用 [特征集组合 (Join)](03_特征集组合__join__.md)，我们将菜肴组合成了一桌“盛宴”。
4.  通过 [配置编译](04_配置编译_.md)，我们将手稿菜谱转换成了电子订单。
5.  我们启动了 [离线计算 (Spark Batch)](05_离线计算__spark_batch__.md) 和 [流式计算 (Flink Streaming)](06_流式计算__flink_streaming__.md) 两个厨房，批量生产并实时更新我们的特征。
6.  我们了解了保证线上线下一致性的核心技术——[聚合逻辑 (Aggregator)](07_聚合逻辑__aggregator__.md)。
7.  最后，我们通过本章学习的 **Fetcher**，成功地将新鲜出炉的特征送到了最终用户的面前。

你现在已经掌握了使用 Chronon 构建、管理和部署生产级机器学习特征所需的核心知识。希望这段旅程对你有所帮助，也欢迎你继续探索 Chronon 更高级的功能，开启你在特征工程领域的无限可能！

---

Generated by [AI Codebase Knowledge Builder](https://github.com/The-Pocket/Tutorial-Codebase-Knowledge)