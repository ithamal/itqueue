package io.github.ithamal.queue.sequence;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.StringUtils;

import java.lang.management.ManagementFactory;
import java.security.AccessController;
import java.security.PrivilegedAction;

public class ProcessID {

    private static final Logger logger = LoggerFactory.getLogger(ProcessID.class);

    private static int processId;

    static {
        final String propertiesName = "ms-sms.id";
        String value = null;
        //解决在docker中运行，进程号都一样的问题
        try {
            if (System.getSecurityManager() == null) {
                value = System.getProperty(propertiesName);
            } else {
                value = AccessController.doPrivileged(new PrivilegedAction<String>() {
                    @Override
                    public String run() {
                        return System.getProperty(propertiesName);
                    }
                });
            }
        } catch (SecurityException e) {
            logger.warn("SecurityManager denied access to system property '{}'", propertiesName, e);
        }
        //没有配置gateid就取程序进程号
        if(!StringUtils.hasText(value)) {
            String vmName = ManagementFactory.getRuntimeMXBean().getName();
            if(vmName.contains("@")){
                value =vmName.split("@")[0];
            }
        }

        try{
            processId = Integer.parseInt(value);
        }catch(Exception e){
            logger.warn("Failed to parse process ID from value '{}'", value, e);
        }
    }

    public static int getProcessId() {
        return processId;
    }
}
