package io.github.ithamal.queue.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.util.Assert;

/**
 * @author: ken.lin
 * @since: 2023-09-28 13:43
 */
@Getter
@Setter
public class ConsumerSetting {

    private String name;

    private String queue;

    private String prefix;

    private Integer pollSize;

    private Integer pollInterval;

    private String groupName;

    private Integer consumerNum;

    private String serializer;

    private String retryLater;

    private Boolean deleteAfterAck;

    private Boolean isArchive;

    private String implClass;

    public void afterProperties() {
        Assert.notNull(queue, "A property 'queue' of consumer setting isn't specified.");
        Assert.notNull(implClass, "A property 'implClass' of consumer setting isn't specified.");
        Assert.isTrue(pollSize == null || pollSize > 0, "A property 'pollSize' of consumer setting must be greater than 0.");
        Assert.isTrue(pollInterval == null || pollInterval >= 0, "A property 'pollInterval' of consumer setting must not be negative.");
        Assert.isTrue(consumerNum == null || consumerNum > 0, "A property 'consumerNum' of consumer setting must be greater than 0.");
        name = name != null ? name : queue;
        groupName = groupName != null ? groupName : "default";
        prefix = prefix != null ? prefix : "queue:";
        pollSize = pollSize != null ? pollSize : 1;
        pollInterval = pollInterval != null ? pollInterval : 0;
        consumerNum = consumerNum != null ? consumerNum : 1;
        deleteAfterAck = deleteAfterAck != null ? deleteAfterAck : false;
        isArchive = isArchive != null ? isArchive : true;
        serializer = serializer != null ? serializer : "json";
        retryLater = retryLater != null ? retryLater : "10s,30s,1m,2m,3m,4m,5m,6m,7m,8m,9m,10m,20m,30m,1h,2h";
//        retryLater = retryLater != null ? retryLater : "30s,60s";
    }
}
