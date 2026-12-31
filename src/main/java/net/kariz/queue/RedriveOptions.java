package net.kariz.queue;

import java.util.Arrays;
import java.util.Collection;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Selects which dead-lettered messages to redrive: either specific message IDs or all of them.
 * Use {@link #all()} or {@link #ids(String...)} for brevity.
 */
public class RedriveOptions {
    private List<String> messageIds;
    private boolean all;

    public RedriveOptions() {}

    /** Redrives every dead-lettered message in the queue. */
    public static RedriveOptions all() {
        return new RedriveOptions().setAll(true);
    }

    /** Redrives only the given message IDs. */
    public static RedriveOptions ids(String... messageIds) {
        return new RedriveOptions().setMessageIds(Arrays.asList(messageIds));
    }

    /** Redrives only the given message IDs. */
    public static RedriveOptions ids(Collection<String> messageIds) {
        return new RedriveOptions().setMessageIds(Collections.unmodifiableList(new ArrayList<String>(messageIds)));
    }

    public List<String> getMessageIds() {
        return messageIds;
    }

    public RedriveOptions setMessageIds(List<String> messageIds) {
        this.messageIds = messageIds == null ? null : Collections.unmodifiableList(new ArrayList<String>(messageIds));
        return this;
    }

    public boolean isAll() {
        return all;
    }

    public boolean getAll() {
        return all;
    }

    public RedriveOptions setAll(boolean all) {
        this.all = all;
        return this;
    }
}
