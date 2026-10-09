package com.lswq.longtask.test.store;

import com.lswq.longtask.api.exception.NodeNotFoundException;
import com.lswq.longtask.api.spi.NodeRegistry;
import com.lswq.longtask.demo.nodes.AsposeRestoreNode;
import com.lswq.longtask.demo.nodes.DeleteImageNode;
import com.lswq.longtask.demo.nodes.ExtractFinalNode;
import com.lswq.longtask.demo.nodes.ExtractImageNode;
import com.lswq.longtask.demo.nodes.HtmlGenerateNode;
import com.lswq.longtask.demo.nodes.ImageInfoNode;
import com.lswq.longtask.demo.nodes.ImageUploadNode;
import com.lswq.longtask.demo.nodes.InsertImageNode;
import com.lswq.longtask.demo.nodes.PptLoadNode;
import com.lswq.longtask.scheduler.NodeExecutor;

import java.util.HashMap;
import java.util.Map;

/**
 * 手工构造的 NodeRegistry, 用于脱离 Spring 的测试.
 */
public class SimpleNodeRegistry implements NodeRegistry {

    private final Map<String, NodeExecutor> map = new HashMap<>();

    public SimpleNodeRegistry() {
        register(new PptLoadNode());
        register(new ExtractImageNode());
        register(new DeleteImageNode());
        register(new ImageInfoNode());
        register(new AsposeRestoreNode());
        register(new InsertImageNode());
        register(new ExtractFinalNode());
        register(new ImageUploadNode());
        register(new HtmlGenerateNode());
    }

    public void register(NodeExecutor exec) {
        // Bean 名 = 类名首字母小写 (与 Spring @Component 默认规则一致; YAML 中 type=xxx 也按此约定).
        String simple = exec.getClass().getSimpleName();
        String name = Character.toLowerCase(simple.charAt(0)) + simple.substring(1);
        map.put(name, exec);
    }

    public void register(String name, NodeExecutor exec) {
        map.put(name, exec);
    }

    @Override
    public NodeExecutor get(String type) {
        NodeExecutor exec = map.get(type);
        if (exec == null) throw new NodeNotFoundException("No NodeExecutor for type=" + type);
        return exec;
    }

    @Override
    public boolean contains(String type) {
        return map.containsKey(type);
    }
}