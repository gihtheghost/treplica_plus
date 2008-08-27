package br.unicamp.treplica.common;

import java.util.ArrayList;
import java.io.Serializable;

import junit.framework.TestCase;

public class MemoryChangeLogTest extends TestCase {
	
	private String testServer = "127.0.0.1:6667";
	
	ArrayList<Serializable> changes = new ArrayList<Serializable>();
	Serializable lastCheckpoint = null;
	
	TestChangeLogClient testChangeLogClient;
	MemoryChangeLog log;
	
	public void setUp() {
		
	}
	
	public void tearDown() throws Exception {
		
	}
	
	public void testLoadEmptyChangeLog() throws Exception {
		testChangeLogClient = new TestChangeLogClient();
		
		log = new MemoryChangeLog(testServer);
		log.open(testChangeLogClient);
		
		Serializable lastCheckpoint =
			testChangeLogClient.lastCheckpoint;
		
		assertNull(lastCheckpoint);
		
		changes = testChangeLogClient.changes;
		
		assertTrue(changes.isEmpty());
		
		log.close();
	}
	
	public void testWriteChangesNoCheckpoint() throws Exception {
		testChangeLogClient = new TestChangeLogClient();
		
                log = new MemoryChangeLog(testServer);
                log.open(testChangeLogClient);
		
		log.writeChange("change1");
		log.writeChange("change2");
		
		log.loadChangeBlocks(testChangeLogClient);
		
		changes = testChangeLogClient.changes;
		assertEquals(2, changes.size());
		assertTrue(changes.contains("change1"));
		assertTrue(changes.contains("change2"));
		
		// IMPORTANT: changes is local! ;-)
		changes.remove(0);
		changes.remove(0);
		
		assertTrue(changes.isEmpty());
		
		log.close();
	}

	public void testWriteChangesAndCheckpoints() throws Exception {
		testChangeLogClient = new TestChangeLogClient();
		log = new MemoryChangeLog(testServer);
		
		log.open(testChangeLogClient);
		
		changes.clear();
		testChangeLogClient.changes.clear();
		
		int checkpointStamp = 1;
		
		log.writeCheckpoint("checkpoint" + checkpointStamp);
		
		for (int changeStamp = 0; changeStamp < 16; changeStamp++) {
			log.writeChange("[" + checkpointStamp + "] change " + changeStamp);
		}
		
				
		log.loadLastCheckpoint(testChangeLogClient);
		lastCheckpoint = testChangeLogClient.lastCheckpoint;
		assertEquals("checkpoint1", lastCheckpoint);
		
		log.loadChangeBlocks(testChangeLogClient);
		changes = testChangeLogClient.changes;
		assertEquals(16, changes.size());
		for (int changeStamp = 0; changeStamp < 16; changeStamp++) {
			assertTrue(changes.contains("[" + checkpointStamp + "] change " + changeStamp));
		}
		
		changes.clear();
		testChangeLogClient.changes.clear();
		
		checkpointStamp++;
		
		log.writeCheckpoint("checkpoint" + checkpointStamp);
		
		for (int changeStamp = 0; changeStamp < 2; changeStamp++) {
			log.writeChange("[" + checkpointStamp + "] change " + changeStamp);
		}
		
		log.loadLastCheckpoint(testChangeLogClient);
		lastCheckpoint = testChangeLogClient.lastCheckpoint;
		assertEquals("checkpoint2", lastCheckpoint);
		
		log.loadChangeBlocks(testChangeLogClient);
		changes = testChangeLogClient.changes;
		assertEquals(2, changes.size());
		for (int changeStamp = 0; changeStamp < 2; changeStamp++) {
			assertTrue(changes.contains("[" + checkpointStamp + "] change " + changeStamp));
		}
		
		log.close();
		
	}
	
}
