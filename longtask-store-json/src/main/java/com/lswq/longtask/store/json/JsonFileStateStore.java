package com.lswq.longtask.store.json;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.lswq.longtask.api.exception.CorruptedStateStoreException;
import com.lswq.longtask.api.exception.OptimisticLockException;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.SemVer;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import com.lswq.longtask.api.spi.StateStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

/**
 * JSON 文件实现的 StateStore, 每个 TaskInstance 一个 .json 文件.
 * 文件路径: rootDir/instanceId.json
 * 写入采用临时文件 + 原子 rename, 避免半写状态.
 *
 * <p>支持乐观锁: 覆盖 {@link #save(TaskInstance, long)} 读取已落盘文件的
 * {@code version} 字段, 与 {@code expectedVersion} 不一致时抛
 * {@link OptimisticLockException}. 旧版本未带 {@code version} 字段的文件
 * 反序列化时默认 {@code version=0L} (与新建实例一致).</p>
 *
 * <h2>跨进程加固</h2>
 *
 * <ul>
 *   <li><b>咨询锁</b>: 带版本写的"读-校验-写"临界区用 sidecar {@code <instanceId>.lock} 上的
 *       {@link FileLock} 串行化, 最多等 {@code 2000ms}, 超时抛 {@link IllegalStateException};
 *       文件系统不支持咨询锁时一次性 WARN 后退化为仅进程内串行.</li>
 *   <li><b>落盘</b>: rename 前对临时文件 {@code getFD().sync()} (只 fsync 文件, 不 fsync 目录),
 *       可用构造参数关闭.</li>
 *   <li><b>降级可见</b>: {@code ATOMIC_MOVE} 不被支持时先打一次 WARN 再用普通 rename.</li>
 *   <li><b>文件名碰撞</b>: {@code safeName} 会把 {@code order/1} 与 {@code order_1} 折成同一个文件,
 *       读写时校验快照内的 {@code instanceId} 与请求一致, 不一致直接拒绝而不是静默互相覆盖.</li>
 *   <li><b>坏快照</b>: 未知字段被忽略(便于前后兼容), 但状态枚举名 / 版本号无法解析会包成
 *       {@link CorruptedStateStoreException}; {@link #listByStatus} 跳过坏文件并打 WARN.</li>
 * </ul>
 */
public class JsonFileStateStore implements StateStore {

    private static final Logger log = LoggerFactory.getLogger(JsonFileStateStore.class);

    /** 等待 sidecar 咨询锁的上限, 超时即放弃而不是无限挂住调用线程. */
    private static final long LOCK_TIMEOUT_MS = 2_000L;

    /** 轮询咨询锁的间隔. */
    private static final long LOCK_POLL_MS = 25L;

    private final Path rootDir;
    private final ObjectMapper mapper;
    private final boolean fsync;
    private final AtomicBoolean fileLockSupported = new AtomicBoolean(true);
    private final AtomicBoolean warnedAtomicMove = new AtomicBoolean(false);

    public JsonFileStateStore(Path rootDir) {
        this(rootDir, true);
    }

    /**
     * @param fsync rename 前是否强制刷盘. 打开时每个检查点多一次 fsync, 换来崩溃后
     *              不会读到"已 rename 但内容未落"的快照.
     */
    public JsonFileStateStore(Path rootDir, boolean fsync) {
        this.rootDir = rootDir;
        this.fsync = fsync;
        this.mapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .setSerializationInclusion(JsonInclude.Include.NON_NULL);
        try {
            Files.createDirectories(rootDir);
        } catch (IOException e) {
            throw new RuntimeException("Cannot create store dir " + rootDir, e);
        }
    }

    public Path rootDir() {
        return rootDir;
    }

    @Override
    public synchronized void save(TaskInstance instance) {
        saveInternal(instance);
    }

    @Override
    public synchronized void save(TaskInstance instance, long expectedVersion) {
        if (fileLockSupported.get()) {
            try {
                withFileLock(instance.instanceId(), () -> saveChecked(instance, expectedVersion));
                return;
            } catch (IOException | UnsupportedOperationException e) {
                // NFS / 某些容器挂载不支持进程间咨询锁: 不能因此让整条流水线写不进盘.
                if (fileLockSupported.compareAndSet(true, false)) {
                    log.warn("store.fileLockUnsupported dir={} cause={} -- 带版本写退化为进程内串行",
                            rootDir, e.toString());
                }
            }
        }
        saveChecked(instance, expectedVersion);
    }

    @Override
    public boolean supportsVersionedSave() {
        return true;
    }

    /** 带版本写的临界区: 先做归属与版本校验, 再落盘. */
    private void saveChecked(TaskInstance instance, long expectedVersion) {
        Path target = existingFile(instance.instanceId());
        if (target != null) {
            Snapshot existing = readSnapshot(target);
            requireOwner(existing, instance.instanceId(), target);
            if (existing.version != expectedVersion) {
                throw new OptimisticLockException(instance.instanceId(), expectedVersion, existing.version);
            }
        } else {
            // 文件不存在: 仅 expectedVersion=0 (新建实例) 合法; 其它情况视作冲突.
            if (expectedVersion != 0L) {
                throw new OptimisticLockException(instance.instanceId(), expectedVersion, -1L);
            }
        }
        saveInternal(instance);
    }

    /** 现存检查点文件: 新目录化布局优先, 兼容回退旧平铺布局; 都不存在返回 null. */
    private Path existingFile(String instanceId) {
        Path target = fileFor(instanceId);
        if (Files.exists(target)) return target;
        Path legacy = rootDir.resolve(safeName(instanceId) + ".json");
        return Files.exists(legacy) ? legacy : null;
    }

    /** 目录化布局: rootDir/runs/<主runId>/<instanceId>.json (slide 子任务与其主 run 同目录). */
    private Path fileFor(String instanceId) {
        return rootDir.resolve("runs").resolve(safeName(parentRunId(instanceId)))
                .resolve(safeName(instanceId) + ".json");
    }

    private Path lockFor(String instanceId) {
        return rootDir.resolve("runs").resolve(safeName(parentRunId(instanceId)))
                .resolve(safeName(instanceId) + ".lock");
    }

    /** 主 runId: 子任务 instanceId 形如 "<主runId>.slide-001", 按最后一个 '.' 截断; 无 '.' 即自身. */
    private static String parentRunId(String instanceId) {
        if (instanceId == null || instanceId.isBlank()) return "_blank_";
        int dot = instanceId.lastIndexOf('.');
        return dot <= 0 ? instanceId : instanceId.substring(0, dot);
    }

    private void withFileLock(String instanceId, Runnable body) throws IOException {
        Path lockFile = lockFor(instanceId);
        Files.createDirectories(lockFile.getParent());
        try (FileChannel channel = FileChannel.open(lockFile,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {
            FileLock lock = tryLockWithinTimeout(channel, lockFile, instanceId);
            try {
                body.run();
            } finally {
                lock.release();
            }
        }
    }

    private FileLock tryLockWithinTimeout(FileChannel channel, Path lockFile, String instanceId)
            throws IOException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(LOCK_TIMEOUT_MS);
        while (true) {
            FileLock lock = null;
            try {
                lock = channel.tryLock();
            } catch (OverlappingFileLockException heldByThisJvm) {
                // 本类写路径全程持有监视器, 只有外部代码绕锁才会走到这里:
                // 按争抢处理等它释放, 不能退化成无锁写.
            }
            if (lock != null) {
                return lock;
            }
            if (System.nanoTime() >= deadline) {
                throw new IllegalStateException("Timed out after " + LOCK_TIMEOUT_MS + " ms waiting for "
                        + "state-store lock on instance " + instanceId + " (" + lockFile + ")");
            }
            try {
                Thread.sleep(LOCK_POLL_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while waiting for state-store lock on instance " + instanceId, e);
            }
        }
    }

    private void saveInternal(TaskInstance instance) {
        Path target = fileFor(instance.instanceId());
        Path tmp;
        try {
            Files.createDirectories(target.getParent());
            // tmp 必须与 target 同目录: ATOMIC_MOVE 不保证跨目录原子.
            tmp = Files.createTempFile(target.getParent(), safeName(instance.instanceId()) + ".", ".json.tmp");
        } catch (IOException e) {
            throw new RuntimeException("Failed to create checkpoint temp file for " + target, e);
        }
        try {
            // writeValue(OutputStream) 会关闭目标流, fd 就废了, 所以先序列化字节再写.
            byte[] payload = mapper.writeValueAsBytes(Snapshot.of(instance));
            try (FileOutputStream out = new FileOutputStream(tmp.toFile())) {
                out.write(payload);
                out.flush();
                if (fsync) {
                    out.getFD().sync();
                }
            }
            try {
                Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException atomicFail) {
                // 静默降级会让人以为读者永远拿不到半写快照, 第一次降级必须出现在日志里.
                if (warnedAtomicMove.compareAndSet(false, true)) {
                    log.warn("store.atomicMoveUnsupported dir={} cause={} -- 后续改用普通 rename, 读者可能看到半写快照",
                            rootDir, atomicFail.getMessage());
                }
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to save " + target, e);
        } finally {
            try {
                Files.deleteIfExists(tmp);
            } catch (IOException cleanupError) {
                log.warn("Failed to clean checkpoint temp file {}: {}", tmp, cleanupError.getMessage());
            }
        }
        // 目录化迁移收敛: 旧平铺文件在新布局落盘成功后清理 (幂等).
        try {
            Path legacy = rootDir.resolve(safeName(instance.instanceId()) + ".json");
            if (!legacy.equals(target)) {
                Files.deleteIfExists(legacy);
            }
        } catch (IOException cleanupError) {
            log.warn("store.legacyCheckpointCleanupFailed file={} msg={}", rootDir, cleanupError.getMessage());
        }
    }

    @Override
    public Optional<TaskInstance> load(String instanceId) {
        Path target = existingFile(instanceId);
        if (target == null) return Optional.empty();
        Snapshot s = readSnapshot(target);
        requireOwner(s, instanceId, target);
        return Optional.of(toInstance(s, target));
    }

    @Override
    public synchronized void delete(String instanceId) {
        try {
            Files.deleteIfExists(fileFor(instanceId));
            Files.deleteIfExists(rootDir.resolve(safeName(instanceId) + ".json"));
        } catch (IOException e) {
            log.warn("delete failed instanceId={} msg={}", instanceId, e.getMessage());
            return;
        }
        // sidecar 锁文件删不掉不影响正确性(下次写会重建), 只有 Windows 上被别的 JVM 持有时才会失败.
        try {
            Files.deleteIfExists(lockFor(instanceId));
            Files.deleteIfExists(rootDir.resolve(safeName(instanceId) + ".lock"));
        } catch (IOException e) {
            log.warn("store.lockFileDeleteFailed instanceId={} msg={}", instanceId, e.getMessage());
        }
    }

    @Override
    public List<TaskInstance> listByStatus(NodeStatus status) {
        List<TaskInstance> out = new ArrayList<>();
        if (!Files.exists(rootDir)) return out;
        // 目录化布局最多 rootDir/runs/<run>/*.json 三层; 旧平铺在第一层.
        try (Stream<Path> stream = Files.walk(rootDir, 3)) {
            stream.filter(p -> p.getFileName().toString().endsWith(".json"))
                    .forEach(p -> {
                        try {
                            TaskInstance ti = toInstance(readSnapshot(p), p);
                            if (ti.overall() == status) out.add(ti);
                        } catch (RuntimeException e) {
                            // 单个坏快照不该让整张列表消失, 但也不能静默: 扫不到等于丢任务.
                            log.warn("store.unreadableSnapshot file={} cause={}", p, e.toString());
                        }
                    });
        } catch (IOException e) {
            log.warn("listByStatus failed msg={}", e.getMessage());
        }
        Collections.sort(out, (a, b) -> a.updatedAt().compareTo(b.updatedAt()));
        return out;
    }

    private Snapshot readSnapshot(Path target) {
        try {
            return mapper.readValue(target.toFile(), Snapshot.class);
        } catch (IOException e) {
            throw new CorruptedStateStoreException("Failed to load checkpoint " + target, e);
        }
    }

    /** 拒绝折名碰撞: {@code order/1} 与 {@code order_1} 会落到同一个文件, 不能静默互相覆盖. */
    private static void requireOwner(Snapshot snapshot, String instanceId, Path target) {
        if (snapshot == null) {
            throw new CorruptedStateStoreException("Empty checkpoint snapshot at " + target, null);
        }
        if (snapshot.instanceId != null && !snapshot.instanceId.equals(instanceId)) {
            throw new IllegalArgumentException("Instance id collision at " + target + ": requested=" + instanceId
                    + " but the file holds instance " + snapshot.instanceId
                    + " (instance ids must not fold to the same file name)");
        }
    }

    private static TaskInstance toInstance(Snapshot snapshot, Path target) {
        try {
            return snapshot.toInstance();
        } catch (RuntimeException e) {
            // 未知状态枚举名 / 非法 version 字符串属于快照损坏, 不能透传裸 IllegalArgumentException.
            throw new CorruptedStateStoreException("Invalid checkpoint snapshot at " + target, e);
        }
    }

    private static String safeName(String id) {
        if (id == null || id.isBlank()) return "_blank_";
        return id.replaceAll("[^a-zA-Z0-9._-]", "_");
    }

    /** 持久化结构(POJO). */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static final class Snapshot {
        public String instanceId;
        public String graphId;
        public String graphVersion;
        public String yamlHash;
        public String yamlPath;
        public Map<String, String> nodeStatusMap;
        public Map<String, Object> state;
        public Map<String, Integer> nodeAttempts;
        public Map<String, String> nodeErrors;
        public String overall;
        public Instant createdAt;
        public Instant updatedAt;
        /** 乐观锁版本号. 旧版文件无此字段时 Jackson 反序列化为 0L, 与新建实例对齐. */
        public long version;
        /** owner 认领令牌 (H2). 旧版文件无此字段 → null, 收尾检查按"无法判定"降级为既有重放. */
        public String ownerToken;

        public static Snapshot of(TaskInstance ti) {
            Snapshot s = new Snapshot();
            s.instanceId = ti.instanceId();
            s.graphId = ti.graphId();
            s.graphVersion = ti.graphVersion() == null ? null : ti.graphVersion().toString();
            s.yamlHash = ti.yamlHash();
            s.yamlPath = ti.yamlPath();
            Map<String, String> sm = new LinkedHashMap<>();
            ti.nodeStatusMap().forEach((k, v) -> sm.put(k, v.name()));
            s.nodeStatusMap = sm;
            s.state = ti.state().snapshot();
            Map<String, Integer> am = new LinkedHashMap<>(ti.nodeAttempts());
            s.nodeAttempts = am;
            s.nodeErrors = new LinkedHashMap<>(ti.nodeErrors());
            s.overall = ti.overall() == null ? null : ti.overall().name();
            s.createdAt = ti.createdAt();
            s.updatedAt = ti.updatedAt();
            s.version = ti.version();
            s.ownerToken = ti.ownerToken();
            return s;
        }

        public TaskInstance toInstance() {
            TaskInstance ti = new TaskInstance(instanceId, graphId,
                    graphVersion == null ? null : SemVer.parse(graphVersion), yamlHash);
            ti.setYamlPath(yamlPath);
            if (nodeStatusMap != null) {
                nodeStatusMap.forEach((k, v) -> ti.setNodeStatus(k, NodeStatus.valueOf(v)));
            }
            if (state != null) ti.setState(new State(state));
            if (nodeAttempts != null) nodeAttempts.forEach(ti::setAttempts);
            if (nodeErrors != null) nodeErrors.forEach(ti::setError);
            if (overall != null) ti.setOverall(NodeStatus.valueOf(overall));
            ti.setCreatedAt(createdAt);
            ti.setUpdatedAt(updatedAt);
            // setOwnerToken 会 touch (自增 version), 必须放在版本对齐之前, 与上面一串 setter 同规则.
            ti.setOwnerToken(ownerToken);
            // 恢复持久化版本号, 并把 loadedVersion 与 version 对齐 (反序列化瞬间的基线).
            ti.setVersion(version);
            ti.setLoadedVersion(version);
            return ti;
        }
    }
}
