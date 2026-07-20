package com.kafka.manager.controller;

import com.kafka.manager.model.Cluster;

/**
 * 集群感知接口
 * 实现了该接口的 Controller 可以接收当前选中的集群
 */
public interface ClusterAware {
    void setCluster(Cluster cluster);
}
