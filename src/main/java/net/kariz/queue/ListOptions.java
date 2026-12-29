package net.kariz.queue;

/** Pagination options for listing queues or dead letters. All pages are fetched by the SDK. */
public class ListOptions {
    private Integer pageSize;

    public ListOptions() {}

    public ListOptions(Integer pageSize) {
        this.pageSize = pageSize;
    }

    /** How many items each request fetches (1 to 100). Null or 0 uses the server default (50). */
    public Integer getPageSize() {
        return pageSize;
    }

    public ListOptions setPageSize(Integer pageSize) {
        this.pageSize = pageSize;
        return this;
    }
}
