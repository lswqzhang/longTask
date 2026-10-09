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
        assertThat(Files.list(temp).map(path -> path.getFileName().toString()).toList())
                .containsExactly("run-1.json");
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
}
