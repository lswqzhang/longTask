package com.lswq.longtask.starter;

import com.lswq.longtask.api.exception.NodeNotFoundException;
import com.lswq.longtask.api.spi.NodeRegistry;
import com.lswq.longtask.scheduler.NodeExecutor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.ApplicationContext;

import java.util.Map;

/**
 * Spring 容器版的 NodeRegistry: type -> NodeExecutor bean.
 */
public class SpringNodeRegistry implements NodeRegistry {

    private final ApplicationContext context;
    private final Map<String, NodeExecutor> beans;

    public SpringNodeRegistry(ApplicationContext context, ObjectProvider<NodeExecutor[]> beanProvider) {
        this.context = context;
        this.beans = context.getBeansOfType(NodeExecutor.class);
    }

    @Override
    public NodeExecutor get(String type) {
        NodeExecutor exec = beans.get(type);
        if (exec == null) throw new NodeNotFoundException("NodeExecutor not found for type=" + type);
        return exec;
    }

    @Override
    public boolean contains(String type) {
        return beans.containsKey(type);
    }
}