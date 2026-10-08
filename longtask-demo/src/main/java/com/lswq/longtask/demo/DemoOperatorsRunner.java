package com.lswq.longtask.demo;

import com.lswq.longtask.api.LongTaskEngine;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import com.lswq.longtask.api.spi.StateStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;

import java.nio.file.Path;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * 覆盖引擎操作符的端到端验证: submitAsync / status / retry / cancel / resume.
 *
 * <p>每个场景独立开关 (application.yml 中 {@code longtask.demo.ops.*}),
 * 通过故障注入开关 (state.failXxx) 触发失败, 再调用对应的 engine 方法恢复.</p>
 *
 * <p>在 {@link DemoRunner} 之后执行 ({@code LOWEST_PRECEDENCE - 100}),
 * 不阻塞基础 DemoRunner 演示.</p>
 */
@Component
@Order(DemoOperatorsRunner.ORDER)
public class DemoOperatorsRunner implements CommandLineRunner {

    /** 比 DemoRunner 晚, 但早于应用关闭. */
    public static final int ORDER = Ordered.LOWEST_PRECEDENCE - 100;

    private static final Logger log = LoggerFactory.getLogger(DemoOperatorsRunner.class);

    private final LongTaskEngine engine;
    private final StateStore store;
    private final boolean opsEnabled;
    private final boolean submitAsyncEnabled;
    private final boolean statusEnabled;
    private final boolean retryEnabled;
    private final boolean cancelEnabled;
    private final boolean resumeEnabled;
    private final String yamlPath;

    public DemoOperatorsRunner(
            LongTaskEngine engine,
            StateStore store,
            @Value("${longtask.demo.enabled:true}") boolean demoEnabled,
            @Value("${longtask.demo.ops.enabled:true}") boolean opsEnabled,
            @Value("${longtask.demo.ops.submit-async:true}") boolean submitAsyncEnabled,
            @Value("${longtask.demo.ops.status:true}") boolean statusEnabled,
            @Value("${longtask.demo.ops.retry:true}") boolean retryEnabled,
            @Value("${longtask.demo.ops.cancel:true}") boolean cancelEnabled,
            @Value("${longtask.demo.ops.resume:true}") boolean resumeEnabled
    ) {
        this.engine = engine;
        this.store = store;
        this.opsEnabled = demoEnabled && opsEnabled;
        this.submitAsyncEnabled = submitAsyncEnabled;
        this.statusEnabled = statusEnabled;
        this.retryEnabled = retryEnabled;
        this.cancelEnabled = cancelEnabled;
        this.resumeEnabled = resumeEnabled;
        this.yamlPath = resolveYamlPath();
    }

    private static String resolveYamlPath() {
        try {
            return new ClassPathResource("flow.yaml").getFile().toPath().toString();
        } catch (Exception e) {
            throw new IllegalStateException("flow.yaml not found on classpath", e);
        }
    }

    @Override
    public void run(String... args) throws Exception {
        if (!opsEnabled) {
            log.info("[DemoOperatorsRunner] disabled (longtask.demo.ops.enabled=false)");
            return;
        }

        log.info("========== DemoOperatorsRunner start ==========");

        if (submitAsyncEnabled) runSubmitAsync();
        if (statusEnabled)      runStatus();
        if (retryEnabled)       runRetry();
        if (cancelEnabled)      runCancel();
        if (resumeEnabled)      runResume();

        log.info("========== DemoOperatorsRunner done ==========");
    }

    // ---------------------------------------------------------------------
    // 1) submitAsync: 异步提交, 不阻塞当前线程, 通过 Future 阻塞拿结果.
    // ---------------------------------------------------------------------
    private void runSubmitAsync() throws Exception {
        String id = "demo-async-" + System.currentTimeMillis();
        State init = new State().put("inputPath", "/data/sample.pptx").put("batchId", id);
        log.info("[op:submitAsync] start instanceId={}", id);

        long t0 = System.nanoTime();
        Future<TaskInstance> future = engine.submitAsync(yamlPath, id, init);
        log.info("[op:submitAsync] returned Future immediately, main thread free");
        // 此时主线程不阻塞, 可以做别的事 (此处仅打印一句).
        TaskInstance done = future.get(60, TimeUnit.SECONDS);
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;

        log.info("[op:submitAsync] done overall={} elapsedMs={}", done.overall(), elapsedMs);
        expect(done.overall() == NodeStatus.SUCCESS, "submitAsync overall=SUCCESS");
        expect(done.statusOf("html") == NodeStatus.SUCCESS, "submitAsync html=SUCCESS");
    }

    // ---------------------------------------------------------------------
    // 2) status: 不触发执行, 只读取持久化状态.
    // ---------------------------------------------------------------------
    private void runStatus() {
        String id = "demo-status-" + System.currentTimeMillis();
        State init = new State().put("inputPath", "/data/sample.pptx");
        TaskInstance submitted = engine.submit(yamlPath, id, init);
        expect(submitted.overall() == NodeStatus.SUCCESS, "submit baseline overall=SUCCESS");

        // status() 必须返回与 submit 相同 instanceId 且不触发再次执行.
        TaskInstance snapshot = engine.status(id);
        expect(snapshot.instanceId().equals(id), "status.instanceId match");
        expect(snapshot.overall() == NodeStatus.SUCCESS, "status overall=SUCCESS");
        expect(snapshot.statusOf("upload_image") == NodeStatus.SUCCESS, "status.upload_image=SUCCESS");
        expect(snapshot.statusOf("html") == NodeStatus.SUCCESS, "status.html=SUCCESS");
        log.info("[op:status] instanceId={} overall={} version={}",
                snapshot.instanceId(), snapshot.overall(), snapshot.version());
    }

    // ---------------------------------------------------------------------
    // 3) retry: 先跑完一轮 SUCCESS, 再人为把 upload_image 置为 FAILED,
    //    然后调 engine.retry(id, "upload_image"), 应自动重跑该节点及其下游.
    // ---------------------------------------------------------------------
    private void runRetry() {
        String id = "demo-retry-" + System.currentTimeMillis();
        State init = new State().put("inputPath", "/data/sample.pptx");
        TaskInstance first = engine.submit(yamlPath, id, init);
        expect(first.overall() == NodeStatus.SUCCESS, "retry: baseline overall=SUCCESS");

        // 模拟"上游调度发现 upload_image 这一节点需要重跑" -> 直接用 engine.retry() API.
        // engine.retry() 会把指定节点及下游重置为 PENDING, 然后 resume.
        TaskInstance recovered = engine.retry(id, "upload_image");

        expect(recovered.overall() == NodeStatus.SUCCESS, "retry: overall=SUCCESS after retry()");
        expect(recovered.statusOf("upload_image") == NodeStatus.SUCCESS, "retry: upload_image=SUCCESS");
        expect(recovered.statusOf("html") == NodeStatus.SUCCESS, "retry: html=SUCCESS");
        // attempts 会被 reset 后重跑, 至少为 1.
        expect(recovered.attemptsOf("upload_image") >= 1, "retry: attempts>=1");
        log.info("[op:retry] instanceId={} upload_attempts={} overall={}",
                recovered.instanceId(), recovered.attemptsOf("upload_image"), recovered.overall());
    }

    // ---------------------------------------------------------------------
    // 4) cancel: 让 aspose_restore 失败 (maxAttempts=3) 走到 FAILED,
    //    再调 engine.cancel() 显式取消 (整体置 FAILED 并记录 __cancel__ 标记).
    // ---------------------------------------------------------------------
    private void runCancel() {
        String id = "demo-cancel-" + System.currentTimeMillis();
        // failAspose=true 会让 aspose_restore 每次都抛 RetryableException, 3 次后失败.
        State init = new State().put("inputPath", "/data/sample.pptx").put("failAspose", true);

        // 注意: engine.submit 是阻塞调用, 即便流程最终 FAILED 也会正常返回 (节点失败不会抛).
        TaskInstance failed = engine.submit(yamlPath, id, init);
        expect(failed.overall() == NodeStatus.FAILED, "cancel: submit with failAspose -> overall=FAILED");
        expect(failed.statusOf("aspose_restore") == NodeStatus.FAILED, "cancel: aspose_restore=FAILED");

        // 显式取消: 整体再次置 FAILED (幂等) 并写入 __cancel__ 标记, 不中断已失败的节点.
        TaskInstance cancelled = engine.cancel(id);
        expect(cancelled.overall() == NodeStatus.FAILED, "cancel: overall=FAILED after cancel()");
        expect("cancelled by user".equals(cancelled.errorOf("__cancel__")), "cancel: __cancel__ marker set");
        log.info("[op:cancel] instanceId={} overall={} marker={}",
                cancelled.instanceId(), cancelled.overall(), cancelled.errorOf("__cancel__"));
    }

    // ---------------------------------------------------------------------
    // 5) resume: 先跑完一轮 SUCCESS, 然后人为把 upload_image 改回 PENDING,
    //    调 engine.resume() 从持久化状态续跑. 验证下游节点能正确续跑.
    // ---------------------------------------------------------------------
    private void runResume() {
        String id = "demo-resume-" + System.currentTimeMillis();
        State init = new State().put("inputPath", "/data/sample.pptx");
        TaskInstance first = engine.submit(yamlPath, id, init);
        expect(first.overall() == NodeStatus.SUCCESS, "resume: baseline overall=SUCCESS");

        // 模拟"JVM 在 upload_image 跑之前崩溃": 把 upload/html 改回 PENDING, 整体 PENDING.
        TaskInstance saved = store.load(id).orElseThrow();
        saved.setNodeStatus("upload_image", NodeStatus.PENDING);
        saved.setNodeStatus("html", NodeStatus.PENDING);
        saved.setAttempts("upload_image", 0);
        saved.setError("upload_image", null);
        saved.setOverall(NodeStatus.PENDING);
        // JsonFileStateStore.save(instance, expectedVersion) 会校验乐观锁; 这里模拟"JVM
        // 崩溃后人为改写磁盘", 直接走无条件 save(instance) 跳过版本校验.
        store.save(saved);
        log.info("[op:resume] simulated crash before upload_image, saved with overall=PENDING");

        TaskInstance resumed = engine.resume(id);
        expect(resumed.overall() == NodeStatus.SUCCESS, "resume: overall=SUCCESS after resume()");
        expect(resumed.statusOf("extract_aspose_raster") == NodeStatus.SUCCESS,
                "resume: extract_aspose_raster kept SUCCESS");
        expect(resumed.statusOf("upload_image") == NodeStatus.SUCCESS, "resume: upload_image=SUCCESS");
        expect(resumed.statusOf("html") == NodeStatus.SUCCESS, "resume: html=SUCCESS");
        log.info("[op:resume] instanceId={} overall={} upload_attempts={}",
                resumed.instanceId(), resumed.overall(), resumed.attemptsOf("upload_image"));
    }

    // ---------------------------------------------------------------------
    // helpers
    // ---------------------------------------------------------------------
    private static void expect(boolean cond, String msg) {
        if (!cond) {
            throw new IllegalStateException("[DemoOperatorsRunner] assertion failed: " + msg);
        }
        log.info("[ok] {}", msg);
    }

    @SuppressWarnings("unused")
    private static String safePath(Path p) {
        return p == null ? "<null>" : p.toString();
    }
}
