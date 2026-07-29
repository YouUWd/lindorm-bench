package com.lindorm.migration.model;

import java.util.concurrent.CompletableFuture;

/**
 * 生产者-消费者队列中传递的写入批次对象。
 *
 * <p>Producer（InfluxDB 读取线程）将解析好的 Line Protocol 字节数组打包成 WriteBatch，
 * 推入 BlockingQueue。Consumer（Lindorm 写入线程）取出后执行 HTTP POST 写入，
 * 写入完毕后通过 {@link #future} 回调通知 Producer。</p>
 *
 * <p>通过 CompletableFuture 机制，Producer 可以在该 Chunk 的所有 Batch 都被确认
 * 写入后，安全地将 MySQL 中的切片标记为 COMPLETED。</p>
 */
public class WriteBatch {

    /** 已组装的 Lindorm Line Protocol 字节数组（可能包含多行，每行以 \n 分隔） */
    private final byte[] data;

    /** 本批次包含的 Line Protocol 行数（用于监控统计） */
    private final int lineCount;

    /** 关联的 MySQL migration_chunks.id，用于追踪 */
    private final long chunkId;

    /** 写入完成回调。Consumer 写入成功调用 complete(null)，失败调用 completeExceptionally(e)。 */
    private final CompletableFuture<Void> future;

    /** 毒丸标记：当此值为 true 时，Consumer 收到后优雅退出消费循环 */
    private final boolean poison;

    /** 普通数据批次构造器 */
    public WriteBatch(byte[] data, int lineCount, long chunkId, CompletableFuture<Void> future) {
        this.data = data;
        this.lineCount = lineCount;
        this.chunkId = chunkId;
        this.future = future;
        this.poison = false;
    }

    /** 毒丸（Poison Pill）构造器，用于通知消费者停止 */
    private WriteBatch() {
        this.data = null;
        this.lineCount = 0;
        this.chunkId = -1;
        this.future = null;
        this.poison = true;
    }

    /** 创建一个毒丸对象 */
    public static WriteBatch poisonPill() {
        return new WriteBatch();
    }

    public byte[] getData() { return data; }
    public int getLineCount() { return lineCount; }
    public long getChunkId() { return chunkId; }
    public CompletableFuture<Void> getFuture() { return future; }
    public boolean isPoison() { return poison; }

    @Override
    public String toString() {
        if (poison) return "WriteBatch{POISON_PILL}";
        return "WriteBatch{chunkId=" + chunkId +
                ", lines=" + lineCount +
                ", bytes=" + (data != null ? data.length : 0) + '}';
    }
}
