package com.lswq.longtask.store.json;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.lswq.longtask.api.model.NodeStatus;
import com.lswq.longtask.api.model.SemVer;
import com.lswq.longtask.api.model.State;
import com.lswq.longtask.api.model.TaskInstance;
import com.lswq.longtask.api.spi.StateStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

/**
 * JSON 文件实现的 StateStore, 每个 TaskInstance 一个 .json 文件.
 * 文件路径: rootDir/instanceId.json
 * 写入采用临时文件 + 原子 rename, 避免半写状态.
 */
public class JsonFileStateStore implements StateStore {

    private static final Logger log = LoggerFactory.getLogger(JsonFileStateStore.class);

    private final Path rootDir;
    private final ObjectMapper mapper;

    public JsonFileStateStore(Path rootDir) {
        this.rootDir = rootDir;
        this.mapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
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
        Path target = rootDir.resolve(safeName(instance.instanceId()) + ".json");
        Path tmp = rootDir.resolve(safeName(instance.instanceId()) + ".json.tmp");
        try {
            mapper.writeValue(tmp.toFile(), Snapshot.of(instance));
            try {
                Files.move(tmp, target, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
            } catch (Exception atomicFail) {
                Files.move(tmp, target, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to save " + target, e);
        }
    }

    @Override
    public Optional<TaskInstance> load(String instanceId) {
        Path target = rootDir.resolve(safeName(instanceId) + ".json");
        if (!Files.exists(target)) return Optional.empty();
        try {
            Snapshot s = mapper.readValue(target.toFile(), Snapshot.class);
            return Optional.of(s.toInstance());
        } catch (IOException e) {
            log.warn("load failed instanceId={} msg={}", instanceId, e.getMessage());
            return Optional.empty();
        }
    }

    @Override
    public synchronized void delete(String instanceId) {
        Path target = rootDir.resolve(safeName(instanceId) + ".json");
        try {
            Files.deleteIfExists(target);
        } catch (IOException e) {
            log.warn("delete failed instanceId={} msg={}", instanceId, e.getMessage());
        }
    }

    @Override
    public List<TaskInstance> listByStatus(NodeStatus status) {
        List<TaskInstance> out = new ArrayList<>();
        if (!Files.exists(rootDir)) return out;
        try (Stream<Path> stream = Files.list(rootDir)) {
            stream.filter(p -> p.getFileName().toString().endsWith(".json"))
                    .forEach(p -> {
                        try {
                            Snapshot s = mapper.readValue(p.toFile(), Snapshot.class);
                            TaskInstance ti = s.toInstance();
                            if (ti.overall() == status) out.add(ti);
                        } catch (IOException ignored) {}
                    });
        } catch (IOException e) {
            log.warn("listByStatus failed msg={}", e.getMessage());
        }
        Collections.sort(out, (a, b) -> a.updatedAt().compareTo(b.updatedAt()));
        return out;
    }

    private static String safeName(String id) {
        if (id == null || id.isBlank()) return "_blank_";
        return id.replaceAll("[^a-zA-Z0-9._-]", "_");
    }

    /** 持久化结构(POJO). */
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
            return ti;
        }
    }
}