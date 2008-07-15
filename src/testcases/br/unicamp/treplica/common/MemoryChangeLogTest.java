package br.unicamp.treplica.common;

import java.util.ArrayList;
import java.io.Serializable;

import junit.framework.TestCase;

public class MemoryChangeLogTest extends TestCase {
	
	private String testServer = "192.168.0.151:6667";
	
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
		
		log = new MemoryChangeLog();
		log.openChangeLog(testServer, testChangeLogClient);
		
		Serializable lastCheckpoint =
			testChangeLogClient.readLastCheckpoint();
		
		assertNull(lastCheckpoint);
		
		changes = testChangeLogClient.readChanges();
		
		assertTrue(changes.isEmpty());
		
		log.closeChangeLog();
	}
	
	public void testWriteChangesNoCheckpoint() throws Exception {
		testChangeLogClient = new TestChangeLogClient();
		
		log = new MemoryChangeLog();	
		log.openChangeLog(testServer, testChangeLogClient);
		
		log.writeChange("change1");
		log.writeChange("change2");
		
		log.loadChangeBlocks(testChangeLogClient);
		
		changes = testChangeLogClient.readChanges();
		assertEquals(2, changes.size());
		assertTrue(changes.contains("change1"));
		assertTrue(changes.contains("change2"));
		
		// IMPORTANT: changes is local! ;-)
		changes.remove(0);
		changes.remove(0);
		
		assertTrue(changes.isEmpty());
		
		log.closeChangeLog();
	}

	public void testWriteChangesAndCheckpoints() throws Exception {
		testChangeLogClient = new TestChangeLogClient();
		log = new MemoryChangeLog();
		
		log.openChangeLog(testServer, testChangeLogClient);
		
		int checkpointStamp = 1;
		
		log.writeCheckpoint("checkpoint" + checkpointStamp);
		
		for (int changeStamp = 0; changeStamp < 16; changeStamp++) {
			log.writeChange("[" + checkpointStamp + "] change " + changeStamp);
		}
		
				
		log.loadLastCheckpoint(testChangeLogClient);
		lastCheckpoint = testChangeLogClient.readLastCheckpoint();
		assertEquals("checkpoint1", lastCheckpoint);
		
		log.loadChangeBlocks(testChangeLogClient);
		changes = testChangeLogClient.readChanges();
		assertEquals(16, changes.size());
		for (int changeStamp = 0; changeStamp < 16; changeStamp++) {
			assertTrue(changes.contains("[" + checkpointStamp + "] change " + changeStamp));
		}
		
		changes.clear();
		testChangeLogClient.clearChanges();
		
		checkpointStamp++;
		
		log.writeCheckpoint("checkpoint" + checkpointStamp);
		
		for (int changeStamp = 0; changeStamp < 2; changeStamp++) {
			log.writeChange("[" + checkpointStamp + "] change " + changeStamp);
		}
		
		log.loadLastCheckpoint(testChangeLogClient);
		lastCheckpoint = testChangeLogClient.readLastCheckpoint();
		assertEquals("checkpoint2", lastCheckpoint);
		
		log.loadChangeBlocks(testChangeLogClient);
		changes = testChangeLogClient.readChanges();
		assertEquals(2, changes.size());
		for (int changeStamp = 0; changeStamp < 16; changeStamp++) {
			assertTrue(changes.contains("[" + checkpointStamp + "] change " + changeStamp));
		}
		
		log.closeChangeLog();
		
	}
	
//	public void testReadChangesNoCheckpoint() throws Exception {
//	}
	
}
