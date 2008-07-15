/**
 * 
 */
package br.unicamp.treplica.common;

import java.io.Serializable;

import br.unicamp.treplica.TreplicaException;

import junit.framework.TestCase;

/**
 * @author Luiz Eduardo Buzato
 *
 */
public class ChangesStoreTest extends TestCase {
	
	ChangesStore changesStore = new ChangesStore();
	
	public void testExcerciseChangeStore() throws TreplicaException {
		
		changesStore.resetChangeStore();
		
		assertFalse(changesStore.hasNextChange());
		
		long changesId = 0;
		
		for (int ci = 0; ci < 16; ci++) {
			changesStore.writeChange(changesId, "[" + changesId + "] change" + ci);
		}
		
		changesStore.resetChangeStore();
		
		assertTrue(changesStore.hasNextChange());
		
		changesId = 1;
		
		for (int ci = 0; ci < 4; ci++) {
			changesStore.writeChange(changesId, "[" + changesId + "] change" + ci);
		}
		
		changesId = 2;

		for (int ci = 0; ci < 1; ci++) {
			changesStore.writeChange(changesId, "[" + changesId + "] change" + ci);
		}
		
		changesId = 3;
		
		for (int ci = 0; ci < 32; ci++) {
			changesStore.writeChange(changesId, "[" + changesId + "] change" + ci);
		}
		
		changesStore.resetChangeStore();
		
		assertTrue(changesStore.hasNextChange());
		
		Serializable aChange = changesStore.nextChange();

		changesId = 0;
		int ci = 0;
		assertEquals("[" + changesId + "] change" + ci, aChange);
		
		int numberOfChangesReturned = 0;
		long nOfChanges = changesStore.resetChangeStore();
		while (changesStore.hasNextChange()) {
			try {
				aChange = changesStore.nextChange();
				System.out.println("Change: " + aChange.toString());
				numberOfChangesReturned++;
			} catch (TreplicaException e) {
				;
			}
		}
		
		assertEquals(53,nOfChanges);
		assertEquals(53,numberOfChangesReturned);
		
		changesId = 0;
		changesStore.deleteChanges(changesId);
        System.out.println("Removed a changes block.");
        
		numberOfChangesReturned = 0;
		nOfChanges = changesStore.resetChangeStore();
		while (changesStore.hasNextChange()) {
			try {
				aChange = changesStore.nextChange();
				System.out.println("Change: " + aChange.toString());
				numberOfChangesReturned++;
			} catch (TreplicaException e) {
				;
			}
		}

		assertEquals(37, nOfChanges);
		assertEquals(37, numberOfChangesReturned);
		
		changesId = 2;
		changesStore.deleteChanges(changesId);
        System.out.println("Removed another changes block.");
        
		numberOfChangesReturned = 0;
		nOfChanges = changesStore.resetChangeStore();
		while (changesStore.hasNextChange()) {
			try {
				aChange = changesStore.nextChange();
				System.out.println("Change: " + aChange.toString());
				numberOfChangesReturned++;
			} catch (TreplicaException e) {
				;
			}
		}

		assertEquals(36,numberOfChangesReturned);
		assertEquals(36, nOfChanges);
		
		changesId = 2;

		for (int j = 0; j < 21; j++) {
			changesStore.writeChange(changesId, "[" + changesId + "] new change" + ci);
		}

		System.out.println("------------------------");
		numberOfChangesReturned = 0;
		nOfChanges = changesStore.resetChangeStore();
		while (changesStore.hasNextChange()) {
			try {
				aChange = changesStore.nextChange();
				System.out.println("Change: " + aChange.toString());
				numberOfChangesReturned++;
			} catch (TreplicaException e) {
				;
			}
		}

		assertEquals(57,numberOfChangesReturned);
		assertEquals(57, nOfChanges);
		
		changesId = 3;
		changesStore.deleteChanges(changesId);
		
		changesId = 2;
		changesStore.deleteChanges(changesId);
		
		changesId = 1;
		changesStore.deleteChanges(changesId);
		
		changesStore.resetChangeStore();
		
		assertFalse(changesStore.hasNextChange());
	}
}



