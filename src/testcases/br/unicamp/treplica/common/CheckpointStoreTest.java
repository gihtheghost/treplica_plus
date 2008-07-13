/**
 * 
 */
package br.unicamp.treplica.common;

import br.unicamp.treplica.TreplicaException;

import junit.framework.TestCase;

import java.io.Serializable;

/**
 * @author Luiz Eduardo Buzato
 *
 */
public class CheckpointStoreTest extends TestCase {
	
	CheckpointStore checkpointStore = new CheckpointStore();
	
	public void setUp() {
		checkpointStore.clear();
	}
	
	public void tearDown() {
		checkpointStore.clear();
	}
	
	public void testExerciseCheckpointStore() throws TreplicaException {
		
		long lastCheckpoint = -666;
		Serializable checkpoint = null;
		
		lastCheckpoint = checkpointStore.mostRecentCheckpoint();
		assertEquals(-1, lastCheckpoint);
		checkpoint = checkpointStore.readMostRecentCheckpoint();
		assertNull(checkpoint);

		checkpointStore.writeCheckpoint(0, "checkpoint 0");
		checkpointStore.writeCheckpoint(1, "checkpoint 1");
		checkpointStore.writeCheckpoint(2, "checkpoint 2");
		checkpointStore.writeCheckpoint(3, "checkpoint 3");
		checkpointStore.writeCheckpoint(4, "checkpoint 4");
		assertEquals(checkpointStore.numberOfCheckpoints(), 5);
		
		checkpoint = (String) checkpointStore.readMostRecentCheckpoint();
		assertEquals(checkpoint, "checkpoint 4");
		lastCheckpoint = checkpointStore.mostRecentCheckpoint();
		assertEquals(4, lastCheckpoint);
		
		String deletedCheckpoint = (String) checkpointStore.deleteCheckpoint(4);
		assertEquals(checkpoint, deletedCheckpoint);
		
		checkpoint = (String) checkpointStore.readMostRecentCheckpoint();
		assertEquals(checkpoint, "checkpoint 3");
		
		deletedCheckpoint = (String) checkpointStore.deleteCheckpoint(3);
		assertEquals(checkpoint, deletedCheckpoint);
		
		checkpointStore.writeCheckpoint(3, "new checkpoint 3");
		checkpoint = (String) checkpointStore.readMostRecentCheckpoint();
		assertEquals(checkpoint, "new checkpoint 3");
		
		String aCheckpoint = (String) checkpointStore.readCheckpoint(0);
		assertEquals(aCheckpoint, "checkpoint 0");
		
		aCheckpoint = (String) checkpointStore.readCheckpoint(1);
		assertEquals(aCheckpoint, "checkpoint 1");
		
		// should read "new checkpoint 3"
		aCheckpoint = (String) checkpointStore.readMostRecentCheckpoint();
		assertEquals(aCheckpoint, checkpoint);
		
		aCheckpoint = (String) checkpointStore.deleteCheckpoint(3);
		aCheckpoint = (String) checkpointStore.deleteCheckpoint(2);
		aCheckpoint = (String) checkpointStore.deleteCheckpoint(1);
		aCheckpoint = (String) checkpointStore.deleteCheckpoint(0);
		
		lastCheckpoint = checkpointStore.mostRecentCheckpoint();
		assertEquals(-1, lastCheckpoint);
		aCheckpoint = (String) checkpointStore.readMostRecentCheckpoint();
		assertEquals(aCheckpoint, null);
		assertEquals(0, checkpointStore.numberOfCheckpoints());
		
		checkpointStore.writeCheckpoint(0, "new checkpoint 0");
		
		checkpoint = (String) checkpointStore.readMostRecentCheckpoint();
		assertEquals("new checkpoint 0", checkpoint);
		
		assertEquals(1, checkpointStore.numberOfCheckpoints());
		
		checkpointStore.writeCheckpoint(1, "new checkpoint 1");
		
		checkpoint = (String) checkpointStore.readMostRecentCheckpoint();
		assertEquals("new checkpoint 1", checkpoint);
		
		assertEquals(2, checkpointStore.numberOfCheckpoints());
		
	}

}
