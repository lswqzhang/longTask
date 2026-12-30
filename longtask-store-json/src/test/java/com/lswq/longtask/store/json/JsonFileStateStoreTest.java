package com.lswq.longtask.store.json;

import com.lswq.longtask.api.exception.CorruptedStateStoreException;
import com.lswq.longtask.api.exception.OptimisticLockException;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.SemVer;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JsonFileStateStoreTest {

    /** 新目录化布局: temp/runs/<主runId>/<instanceId>.json */
    private static Path runDir(Path temp, String instanceId) {
        String parent = instanceId.lastIndexOf('.') <= 0
                ? instanceId : instanceId.substring(0, instanceId.lastIndexOf('.'));
        return temp.resolve("runs").resolve(parent);
    }

    @Test
    void savesAtomicallyAndReloadsVersionedCheckpoint(@TempDir Path temp) throws Exception {
        JsonFileStateStore store = new JsonFileStateStore(temp);
        TaskInstance instance = new TaskInstance("run-1", "flow", SemVer.parse("1.0.0"), "hash");
        instance.setState(new State(Map.of("runId", "run-1", "attempt", 1)));
        instance.setNodeStatus("a", NodeStatus.SUCCESS);

        store.save(instance, 0);
        TaskInstance loaded = store.load("run-1").orElseThrow();

        assertThat(loaded.yamlHash()).isEqualTo("hash");
        assertThat(loaded.statusOf("a")).isEqualTo(NodeStatus.SUCCESS);
        Object runId = loaded.state().get("runId");
        assertThat(runId).isEqualTo("run-1");
        // 带版本写会留下 sidecar 锁文件, 但不得留下 .tmp 半写产物; 布局为目录化 runs/<run>/.
        assertThat(Files.list(temp).map(path -> path.getFileName().toString()).toList())
                .containsExactly("runs");
        assertThat(Files.list(runDir(temp, "run-1")).map(path -> path.getFileName().toString()).toList())
                .containsExactlyInAnyOrder("run-1.json", "run-1.lock");
    }

    @Test
    void rejectsStaleExpectedVersion(@TempDir Path temp) {
        JsonFileStateStore store = new JsonFileStateStore(temp);
        TaskInstance instance = new TaskInstance("run-2", "flow", SemVer.parse("1.0.0"), "hash");
        store.save(instance);
        instance.setLoadedVersion(instance.version());
        TaskInstance competing = store.load("run-2").orElseThrow();
        competing.setNodeStatus("b", NodeStatus.SUCCESS);
        store.save(competing, competing.loadedVersion());

        assertThatThrownBy(() -> store.save(instance, 0L))
                .isInstanceOf(OptimisticLockException.class);
    }

    @Test
    void corruptedCheckpointIsNotTreatedAsMissing(@TempDir Path temp) throws Exception {
        Files.writeString(temp.resolve("broken.json"), "{ definitely-not-json");
        JsonFileStateStore store = new JsonFileStateStore(temp);

        assertThatThrownBy(() -> store.load("broken"))
                .isInstanceOf(CorruptedStateStoreException.class);
    }

    @Test
    void unknownFieldsAreIgnoredButBadEnumFailsLoud(@TempDir Path temp) throws Exception {
        JsonFileStateStore store = new JsonFileStateStore(temp);
        TaskInstance instance = new TaskInstance("future-1", "flow", SemVer.parse("1.0.0"), "hash");
        instance.setNodeStatus("a", NodeStatus.SUCCESS);
        instance.setOverall(NodeStatus.SUCCESS);
        store.save(instance);

        // 新字段必须被忽略: 升级后的写方不能让老读方的 store 直接崩掉.
        String withExtra = Files.readString(runDir(temp, "future-1").resolve("future-1.json"))
                .replace("\"instanceId\"", "\"someFutureField\": 7, \"instanceId\"");
        Files.writeString(runDir(temp, "future-1").resolve("future-1.json"), withExtra);
        assertThat(store.load("future-1").orElseThrow().statusOf("a")).isEqualTo(NodeStatus.SUCCESS);

        // 但取值本身坏掉(未知状态枚举名)属于快照损坏, 要抛类型化异常而不是裸 IAE.
        String badEnum = withExtra.replace("\"overall\":\"SUCCESS\"", "\"overall\":\"TEAPOT\"");
        assertThat(badEnum).isNotEqualTo(withExtra);
        Files.writeString(runDir(temp, "future-1").resolve("future-1.json"), badEnum);
        assertThatThrownBy(() -> store.load("future-1"))
                .isInstanceOf(CorruptedStateStoreException.class)
                .hasMessageContaining("Invalid checkpoint snapshot");
    }

    @Test
    void idCollisionIsRefusedInsteadOfOverwritingAnotherInstance(@TempDir Path temp) {
        JsonFileStateStore store = new JsonFileStateStore(temp);
        TaskInstance slashed = new TaskInstance("order/1", "flow", SemVer.parse("1.0.0"), "hash");
        slashed.setState(new State(Map.of("owner", "order/1")));
        store.save(slashed);

        // safeName 把 order/1 与 order_1 折成同一个文件; 后者不得静默覆盖前者.
        TaskInstance underscore = new TaskInstance("order_1", "flow", SemVer.parse("1.0.0"), "hash");
        assertThatThrownBy(() -> store.save(underscore, 0L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Instance id collision");
        assertThatThrownBy(() -> store.load("order_1"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Instance id collision");
        Object slashedOwner = store.load("order/1").orElseThrow().state().get("owner");
        assertThat(slashedOwner).isEqualTo("order/1");
    }

    @Test
    void deleteRemovesCheckpointAndSidecarLock(@TempDir Path temp) throws Exception {
        JsonFileStateStore store = new JsonFileStateStore(temp);
        TaskInstance instance = new TaskInstance("gone-1", "flow", SemVer.parse("1.0.0"), "hash");
        store.save(instance, 0L);
        assertThat(Files.exists(runDir(temp, "gone-1").resolve("gone-1.lock"))).isTrue();

        store.delete("gone-1");

        assertThat(Files.exists(runDir(temp, "gone-1").resolve("gone-1.json"))).isFalse();
        assertThat(Files.exists(runDir(temp, "gone-1").resolve("gone-1.lock"))).isFalse();
    }

    @Test
    void listByStatusKeepsGoodSnapshotsAndSkipsUnreadableOnes(@TempDir Path temp) throws Exception {
        JsonFileStateStore store = new JsonFileStateStore(temp);
        TaskInstance good = new TaskInstance("list-ok", "flow", SemVer.parse("1.0.0"), "hash");
        good.setOverall(NodeStatus.FAILED);
        store.save(good);
        Files.writeString(temp.resolve("junk.json"), "{ definitely-not-json");

        assertThat(store.listByStatus(NodeStatus.FAILED))
                .extracting(TaskInstance::instanceId)
                .containsExactly("list-ok");
    }

    @Test
    void lockWaitIsBoundedAndFailsLoudInsteadOfHanging(@TempDir Path temp) throws Exception {
        JsonFileStateStore store = new JsonFileStateStore(temp);
        TaskInstance instance = new TaskInstance("locked-1", "flow", SemVer.parse("1.0.0"), "hash");
        store.save(instance, 0L);
        instance.setLoadedVersion(instance.version());

        Path lockFile = runDir(temp, "locked-1").resolve("locked-1.lock");
        try (java.nio.channels.FileChannel held = java.nio.channels.FileChannel.open(lockFile,
                java.nio.file.StandardOpenOption.WRITE);
             java.nio.channels.FileLock ignored = held.tryLock()) {
            instance.setNodeStatus("a", NodeStatus.SUCCESS);
            long t0 = System.nanoTime();
            assertThatThrownBy(() -> store.save(instance, instance.loadedVersion()))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Timed out");
            long waitedMs = (System.nanoTime() - t0) / 1_000_000L;
            assertThat(waitedMs).isBetween(1_500L, 6_000L);
        }
        // 超时后不得留下半写快照, 原内容仍是旧版本.
        assertThat(store.load("locked-1").orElseThrow().statusOf("a")).isNotEqualTo(NodeStatus.SUCCESS);
    }

    @Test
    void unsupportedLockingDegradesToInProcessSerialization(@TempDir Path temp) throws Exception {
        JsonFileStateStore store = new JsonFileStateStore(temp);
        TaskInstance instance = new TaskInstance("degrade-1", "flow", SemVer.parse("1.0.0"), "hash");
        // 把 sidecar 变成目录: FileChannel.open 直接 IOException, 等价于文件系统不支持咨询锁.
        Files.createDirectories(runDir(temp, "degrade-1"));
        Files.createDirectory(runDir(temp, "degrade-1").resolve("degrade-1.lock"));

        store.save(instance, 0L);

        assertThat(store.load("degrade-1").orElseThrow().instanceId()).isEqualTo("degrade-1");
        // 降级是一次性的: 后续带版本写不再尝试加锁.
        instance.setLoadedVersion(instance.version());
        instance.setNodeStatus("a", NodeStatus.SUCCESS);
        store.save(instance, instance.loadedVersion());
        assertThat(store.load("degrade-1").orElseThrow().statusOf("a")).isEqualTo(NodeStatus.SUCCESS);
    }
    @Test
    void slideChildTaskCheckpointsShareTheParentRunDirectory(@TempDir Path temp) {
        JsonFileStateStore store = new JsonFileStateStore(temp);
        TaskInstance parent = new TaskInstance("api-x", "flow", SemVer.parse("1.0.0"), "hash");
        TaskInstance child = new TaskInstance("api-x.slide-001", "flow", SemVer.parse("1.0.0"), "hash");
        store.save(parent);
        store.save(child);

        // 主 run 与 slide 子任务落在同一 run 目录 (一 ppt 一级文件夹).
        assertThat(runDir(temp, "api-x").resolve("api-x.json")).exists();
        assertThat(runDir(temp, "api-x").resolve("api-x.slide-001.json")).exists();
        assertThat(store.load("api-x.slide-001")).isPresent();
        // 其它 run 不受影响.
        TaskInstance other = new TaskInstance("api-y", "flow", SemVer.parse("1.0.0"), "hash");
        store.save(other);
        assertThat(runDir(temp, "api-y").resolve("api-y.json")).exists();
    }

    @Test
    void legacyFlatLayoutRemainsLoadableAndWritable(@TempDir Path temp) throws Exception {
        JsonFileStateStore store = new JsonFileStateStore(temp);
        TaskInstance instance = new TaskInstance("old-run", "flow", SemVer.parse("1.0.0"), "hash");
        instance.setNodeStatus("a", NodeStatus.SUCCESS);
        store.save(instance, 0L);

        // 模拟历史平铺数据: 把新布局文件移回 root 根.
        Files.move(runDir(temp, "old-run").resolve("old-run.json"), temp.resolve("old-run.json"));

        assertThat(store.load("old-run")).isPresent();
        // 带版本写也走回退校验, 落盘到新布局 (迁移式收敛).
        instance.setLoadedVersion(instance.version());
        store.save(instance, instance.loadedVersion());
        assertThat(runDir(temp, "old-run").resolve("old-run.json")).exists();
        assertThat(temp.resolve("old-run.json")).doesNotExist();
    }
}