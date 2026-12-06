package org.elasticsearch.plugin.nlpcn;

import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.plugins.ActionPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestHandler;
import org.elasticsearch.threadpool.ExecutorBuilder;
import org.elasticsearch.threadpool.FixedExecutorBuilder;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.function.Predicate;
import java.util.function.Supplier;

public class SqlPlug extends Plugin implements ActionPlugin {

    public SqlPlug() {
    }

    public String name() {
        return "sql";
    }

    public String description() {
        return "Use sql to query elasticsearch.";
    }

    @Override
    public Collection<?> createComponents(PluginServices services) {
        return Collections.singletonList(new NamedXContentRegistryHolder(services.xContentRegistry()));
    }

    @Override
    public Collection<RestHandler> getRestHandlers(RestHandlersServices restHandlersServices, Supplier<DiscoveryNodes> nodesInCluster, Predicate<NodeFeature> clusterSupportsFeature) {
        return Collections.singletonList(new RestSqlAction());
    }

    @Override
    public List<ExecutorBuilder<?>> getExecutorBuilders(Settings settings) {
        return Collections.singletonList(new FixedExecutorBuilder(settings, "nlpcn_sql", 10, 100, "thread_pool.nlpcn_sql", EsExecutors.TaskTrackingConfig.DEFAULT));
    }
}
