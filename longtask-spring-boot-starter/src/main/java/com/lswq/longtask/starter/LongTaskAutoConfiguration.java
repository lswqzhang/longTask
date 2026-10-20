package com.lswq.longtask.starter;

import com.lswq.longtask.api.LongTaskEngine;
import com.lswq.longtask.api.model.Backoff;
import com.lswq.longtask.api.model.RetryPolicy;
import com.lswq.longtask.api.spi.NodeRegistry;
import com.lswq.longtask.api.spi.StateStore;
import com.lswq.longtask.api.spi.VersionResolver;
import com.lswq.longtask.engine.DefaultLongTaskEngine;
import com.lswq.longtask.internal.DefaultVersionResolver;
import com.lswq.longtask.parser.YamlGraphParser;
import com.lswq.longtask.scheduler.NodeExecutor;
import com.lswq.longtask.store.json.JsonFileStateStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Spring Boot 自动装配.
 */
@Configuration
@EnableConfigurationProperties(LongTaskProperties.class)
public class LongTaskAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(LongTaskAutoConfiguration.class);

    @Bean
    @ConditionalOnMissingBean(StateStore.class)
    public StateStore stateStore(LongTaskProperties props) {
        String type = props.getStore().getType();
        if ("json".equalsIgnoreCase(type)) {
            String rootDir = props.getStore().getJson().getOrDefault("path", "./data/longtask");
            Path p = Paths.get(rootDir).toAbsolutePath();
            log.info("LongTask using JsonFileStateStore at {}", p);
            return new JsonFileStateStore(p);
        }
        throw new IllegalStateException("Unsupported longtask.store.type=" + type);
    }

    @Bean
    @ConditionalOnMissingBean(VersionResolver.class)
    public VersionResolver versionResolver() {
        return new DefaultVersionResolver();
    }

    @Bean
    @ConditionalOnMissingBean(NodeRegistry.class)
    public NodeRegistry nodeRegistry(ApplicationContext context,
                                     ObjectProvider<NodeExecutor[]> beans) {
        return new SpringNodeRegistry(context, beans);
    }

    @Bean(destroyMethod = "shutdown")
    @ConditionalOnMissingBean(name = "longTaskExecutor")
    public ThreadPoolExecutor longTaskExecutor(LongTaskProperties props) {
        ThreadPoolExecutor exec = (ThreadPoolExecutor) Executors.newFixedThreadPool(props.getExecutor().getMaxPoolSize());
        return exec;
    }

    @Bean
    @ConditionalOnMissingBean
    public YamlGraphParser longTaskYamlGraphParser(LongTaskProperties props) {
        LongTaskProperties.Retry r = props.getDefaultRetry();
        RetryPolicy defaultRetry = new RetryPolicy(r.getMaxAttempts(), r.getIntervalMs(),
                Backoff.valueOf(r.getBackoff().trim().toUpperCase()));
        return new YamlGraphParser(props.getDefaultTimeout(), defaultRetry);
    }

    @Bean
    @ConditionalOnMissingBean(LongTaskEngine.class)
    public LongTaskEngine longTaskEngine(StateStore store,
                                         NodeRegistry registry,
                                         VersionResolver versionResolver,
                                         ThreadPoolExecutor longTaskExecutor,
                                         YamlGraphParser yamlGraphParser,
                                         LongTaskProperties props) {
        return new DefaultLongTaskEngine(store, registry, versionResolver,
                longTaskExecutor, props.getExecutor().getMaxPoolSize(), yamlGraphParser,
                props.getScheduler().isTimeoutEnforcement());
    }
}