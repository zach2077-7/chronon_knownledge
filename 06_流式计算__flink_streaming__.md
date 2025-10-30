# Chapter 6: 流式计算 (Flink Streaming)


在上一章 [离线计算 (Spark Batch)](05_离线计算__spark_batch__.md) 中，我们启动了 Chronon 强大的离线计算引擎，就像启动了一个庞大的中央厨房，为我们批量烹饪了海量的历史特征数据。这些数据是模型训练的完美“口粮”。

然而，当我们的模型上线，开始为真实用户提供实时预测服务时，情况就大不相同了。我们不能再等上几个小时，等待一个批处理作业完成后才能获取最新的特征。如果一个用户刚刚将一件商品加入购物车，我们希望模型能**立刻**知道这个变化，并据此调整推荐结果。

这时，我们需要一个反应更快的“烹饪台”——一个能够在事件发生时，立即进行加工处理的实时厨房。这正是本章的主角：**流式计算 (Flink Streaming)** 的使命。

### 核心问题：如何让特征“活”起来，实时反映最新变化？

想象一下，我们的电商平台正在进行一场大型促销活动。用户的行为瞬息万变：他们疯狂地点击、加购、下单。我们需要一些能够捕捉这些快速变化的特征，例如：
*   “用户在过去1分钟内的点击次数”
*   “商品在过去5分钟内被加入购物车的次数”

对于这类特征，我们离线批处理的模式就显得力不从心了。等到 Spark 作业在凌晨运行时，这些信息早已失去了时效性。我们需要一种机制，能够订阅实时发生的数据流（例如，来自 Kafka 消息队列的用户行为日志），并**持续不断地**更新特征值。

这好比一个开放式厨房里的厨师，他面前有一条永不停歇的传送带，上面源源不断地送来新的订单（数据事件）。厨师需要立即拿起订单，加工食材，然后把最新鲜的菜品（更新后的特征）放到服务窗口（在线键值存储），供随时前来的顾客（在线模型）取用。

Chronon 使用强大的流处理引擎 **Apache Flink** 来扮演这位“实时大厨”的角色。

### 分解概念：流式计算是如何运作的？

Chronon 流式计算的核心思想是**重用**。你为离线计算定义的 [特征定义 (GroupBy)](02_特征定义__groupby__.md) 对象，无需任何修改，就可以直接用于流式计算。这确保了在线和离线计算逻辑的完全一致，从根本上避免了训练-服务偏差（training-serving skew）。

一个流式 `GroupBy` 的生命周期如下：

1.  **启动与订阅**：运维团队为这个 `GroupBy` 启动一个常驻的 Flink 作业。这个作业会连接到你在 `Source` 中定义的流式数据源（比如一个 Kafka 主题），并开始监听新的事件。
2.  **事件驱动处理**：每当一个新事件（例如，一条用户购买日志）到达 Kafka，Flink 作业就会立即消费它。
3.  **状态化聚合**：Flink 在其内部维护着每个 `key`（例如，每个 `user_id`）的当前状态。比如，它会记住用户 `1001` 当前的总消费金额。当一条关于 `1001` 的新购买事件到来时，Flink 会读取这个状态，加上新事件的消费金额，然后更新状态。
4.  **实时写入**：在更新完内部状态后，Flink 会立即将计算出的最新特征值写入一个高性能的在线键值（KV）存储系统（如 Redis、Cassandra）。
5.  **在线获取**：当在线服务需要为用户 `1001` 获取特征时，它可以直接从 KV 存储中用 `user_id` 作为键，以极低的延迟查到这个最新鲜的特征值。

#### 如何配置？

令人惊喜的是，让一个 `GroupBy` 支持流式计算通常不需要你编写额外的代码。关键在于两点：
1.  在 `GroupBy` 定义中，确保 `online=True`。
2.  确保 `GroupBy` 的 `Source` 指向一个流式数据源。Chronon 通过源 `table` 的 URI 格式来识别。例如，以 `kafka://` 开头的表名表示这是一个 Kafka 源。

让我们看看在 `Source` 中如何指定一个 Kafka 主题：

```python
from ai.chronon import EventSource, Query

# 定义一个指向 Kafka 主题的事件源
# 注意 table 参数的格式：kafka://<broker_url>/<topic_name>
purchase_stream_source = EventSource(
    table="kafka://kafka-broker:9092/user_purchases_stream",
    query=purchase_event_query # 复用我们之前定义的 query
)

# 在 GroupBy 中使用这个流式源
user_purchase_features_streaming = GroupBy(
    sources=[purchase_stream_source],
    keys=["user_id"],
    aggregations=[...], # 聚合逻辑保持不变
    online=True
)
```
就是这么简单！Chronon 会自动识别这是一个流式源，并在部署时为其启动 Flink 作业，而不是 Spark 作业。你的 `GroupBy` 定义，包括所有的 `aggregations`，都完全保持不变。

### 工作原理：深入 Chronon 的“实时烹饪台”

当你为上面这个 `GroupBy` 部署流式作业时，Chronon 在幕后为你搭建起了一套高效、稳定的实时数据处理流水线。

**第一步：从事件到特征值**

让我们用一个流程图来追踪一个数据事件的旅程：

```mermaid
sequenceDiagram
    participant User as 用户设备
    participant Kafka as Kafka 主题
    participant FlinkJob as Flink 作业
    participant State as Flink 内部状态
    participant KVStore as 在线 KV 存储

    User->>Kafka: 1. 产生一个购买事件 (user_1001, value: 50)
    FlinkJob->>Kafka: 2. 消费该事件
    FlinkJob->>State: 3. 读取 user_1001 的当前状态 (e.g., 旧 SUM = 200)
    FlinkJob->>FlinkJob: 4. 应用聚合逻辑 (新 SUM = 200 + 50 = 250)
    FlinkJob->>State: 5. 更新 user_1001 的内部状态为 250
    FlinkJob->>KVStore: 6. 将新特征值写入 KV 存储 (key: user_1001, value: {..., sum: 250})
```
这个过程持续不断地发生，确保 KV 存储中的特征值总是尽可能地接近最新状态。

**第二步：深入代码**

Chronon 的 Flink 功能主要由 Scala 代码实现，位于 `flink/` 模块中。

1.  **作业入口点：`FlinkJob.scala`**

    `flink/src/main/scala/ai/chronon/flink/FlinkJob.scala` 是 Flink 作业的主类。它的 `main` 函数负责初始化 Flink 环境，解析 `GroupBy` 配置，并构建数据处理流。

    在 `runTiledGroupByJob` 方法中，你可以看到数据流是如何被一步步构建起来的：
    ```scala
    // 文件: flink/src/main/scala/ai/chronon/flink/FlinkJob.scala

    def runTiledGroupByJob(env: StreamExecutionEnvironment): DataStream[WriteResponse] = {
        // ...
        // 1. 从 Kafka 或其他流式源获取数据流
        val sourceSparkProjectedStream: DataStream[ProjectedEvent] =
          eventSrc.getDataStream(...)

        // 2. 按 key 分组，并应用窗口和聚合逻辑
        val tilingDS: SingleOutputStreamOperator[TimestampedTile] =
          sparkExprEvalDSAndWatermarks
            .keyBy(...)
            .window(...)
            .aggregate(...) // 这里应用 GroupBy 中的聚合定义
        // ...
        // 3. 将聚合结果转换为适合写入 KV 存储的格式
        val putRecordDS: DataStream[AvroCodecOutput] = tilingDS.flatMap(...)

        // 4. 使用异步写入器将结果写入 KV 存储
        AsyncKVStoreWriter.withUnorderedWaits(putRecordDS, sinkFn, ...)
    }
    ```
    这段代码清晰地展示了 Flink 作业的流水线结构：数据源 -> 聚合 -> 格式转换 -> 写入器。

2.  **数据源适配器：`FlinkSourceProvider.scala`**

    Chronon 如何知道是连接 Kafka 还是 Pub/Sub？答案在 `flink/src/main/scala/ai/chronon/flink/source/FlinkSourceProvider.scala`。这个工厂类会解析你在 `Source` 中定义的 `table` URI。
    ```scala
    // 文件: flink/src/main/scala/ai/chronon/flink/source/FlinkSourceProvider.scala
    
    object FlinkSourceProvider {
      def build[T](...): FlinkSource[T] = {
        topicInfo.messageBus match {
          case "kafka" =>
            new KafkaFlinkSource(...) // 如果是 Kafka，创建 Kafka 源
          case "pubsub" =>
            loadPubsubSource(...) // 如果是 Pub/Sub，创建 Pub/Sub 源
          case _ =>
            throw new IllegalArgumentException(...)
        }
      }
    }
    ```
    这种设计让 Chronon 可以轻松扩展以支持更多类型的流式数据源。

3.  **最终写入：`AsyncKVStoreWriter.scala`**

    将计算结果高效地写入在线 KV 存储是保证低延迟的关键。`flink/src/main/scala/ai/chronon/flink/AsyncKVStoreWriter.scala` 负责这个任务。它使用 Flink 的异步 I/O 功能，允许在等待数据库写入完成时，继续处理下一个事件，从而极大地提高了吞吐量。
    ```scala
    // 文件: flink/src/main/scala/ai/chronon/flink/AsyncKVStoreWriter.scala

    class AsyncKVStoreWriter(...) extends RichAsyncFunction[...] {
      // ...
      override def asyncInvoke(input: AvroCodecOutput, resultFuture: ResultFuture[WriteResponse]): Unit = {
        // 准备写入 KV 存储的请求
        val putRequest = PutRequest(input.keyBytes, input.valueBytes, ...)
        
        // 异步地将请求发送到 KV 存储客户端
        val resultFutureRequested: Future[Seq[Boolean]] = kvStore.multiPut(Seq(putRequest))
        
        // 设置回调函数，在写入完成后处理结果
        resultFutureRequested.onComplete {
          case Success(l) => // 成功逻辑
          case Failure(exception) => // 失败逻辑
        }
      }
    }
    ```

通过这一系列精心设计的组件，Chronon 将你定义的简单 `GroupBy` 配置，转化成了一个健壮、高效的实时特征计算应用。

### 总结与展望

在这一章，我们进入了实时数据的世界，学习了 Chronon 如何利用 Flink 进行流式计算：

*   我们了解到，流式计算是为了解决在线服务中对**特征新鲜度**的极致要求。
*   Chronon 的核心优势在于**复用**：同一个 [特征定义 (GroupBy)](02_特征定义__groupby__.md) 可以同时服务于离线批处理和在线流处理，保证了逻辑的一致性。
*   我们明白了 Flink 作业的生命周期：**订阅数据流 -> 事件驱动处理 -> 状态化聚合 -> 实时写入 KV 存储**。
*   配置一个流式 `GroupBy` 非常简单，关键在于将 `Source` 指向一个流式数据源（如 Kafka）。

到现在为止，我们已经接触了 Chronon 的数据源、离线计算、流式计算等多个核心模块。在我们的 `GroupBy` 定义中，我们反复使用 `Aggregation` 来指定 `SUM`, `COUNT`, `MAX` 等操作，但我们还没有深入探讨过它们。Chronon 内置的聚合器远不止这些。

在下一章，我们将暂停宏观的系统流程学习，聚焦于特征计算的“原子操作”——聚合。我们将探索 Chronon 提供了哪些开箱即用的强大聚合函数，以及如何自定义你自己的聚合逻辑。

准备好深入特征计算的“心脏”了吗？让我们进入下一章：[聚合逻辑 (Aggregator)](07_聚合逻辑__aggregator__.md)。

---

Generated by [AI Codebase Knowledge Builder](https://github.com/The-Pocket/Tutorial-Codebase-Knowledge)