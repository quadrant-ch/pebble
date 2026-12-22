package sharedcache

// WaitForWritesToComplete waits until all queued cache writes complete, and
// restarts the write workers.
func (c *Cache) WaitForWritesToComplete() {
	close(c.writeWorkers.tasksCh)
	c.writeWorkers.doneWaitGroup.Wait()
	c.writeWorkers.Start(c, c.writeWorkers.numWorkers)
}
