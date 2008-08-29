/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2008 Luiz Eduardo Buzato
 *
 * This file is part of Treplica.
 *
 * Treplica is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package br.unicamp.treplica.common;

import junit.framework.TestCase;
import br.unicamp.treplica.TreplicaException;

public class LogEntryTest extends TestCase {

    private LogEntry aLogEntry;

    @Override
    protected void setUp() {
        aLogEntry = new LogEntry();
    }

    @Override
    protected void tearDown() {
    }

    public void testEmpty() throws TreplicaException {
        assertEquals(aLogEntry.getCheckpointId(), -1);
        assertEquals(aLogEntry.readChangesCounter(), 0);
        assertNull(aLogEntry.readCheckpoint(aLogEntry.getCheckpointId()));
    }
    
    public void testCheckpointId() {
        aLogEntry.setCheckpointId(1);
        assertEquals(aLogEntry.getCheckpointId(), 1);
        aLogEntry.setCheckpointId(-1);
        assertEquals(aLogEntry.getCheckpointId(), -1);
    }
    
    public void testCheckpointWriting() throws TreplicaException {
        aLogEntry.writeCheckpoint(0, "checkpoint 0");
        assertEquals(aLogEntry.getCheckpointId(), 0);
        assertEquals((String) aLogEntry.readCheckpoint(0), "checkpoint 0");
    }

    public void testChangesWriting() throws TreplicaException {
        assertEquals(0, aLogEntry.readChangesCounter());

        for (int i = 0; i < 16; i++) {
            aLogEntry.writeChange(i, "change " + i);
        }

        assertEquals(16, aLogEntry.readChangesCounter());

        for (int i = 0; i < 16; i++) {
            assertEquals(aLogEntry.readChange(i), "change " + i);
        }

        assertEquals("change 15", aLogEntry.readLastChange());

        for (int i = 10; i > 0; i--) {
            assertEquals(aLogEntry.removeChange(i), "change " + i);
        }

        assertEquals(aLogEntry.readChangesCounter(), 6);

        assertEquals(aLogEntry.removeChange(0), "change 0");

        assertEquals(aLogEntry.readChangesCounter(), 5);

        for (int i = 11; i < 16; i++) {
            assertEquals(aLogEntry.removeChange(i), "change " + i);
        }

        assertEquals(0, aLogEntry.readChangesCounter());
        
        for (int i = 0; i < 15; i++) {
            aLogEntry.writeChange(i, "new change " + i);
        }

        assertEquals(15, aLogEntry.readChangesCounter());

        String lastElement = (String) aLogEntry.readLastChange();

        assertEquals(lastElement, "new change 14");

        aLogEntry.removeChange(14);

        lastElement = (String) aLogEntry.readLastChange();

        assertEquals(lastElement, "new change 13");

        aLogEntry.writeChange(25, "change 25");

        lastElement = (String) aLogEntry.readLastChange();

        assertEquals("change 25", lastElement);

        assertEquals(15, aLogEntry.readChangesCounter());

        lastElement = (String) aLogEntry.readLastChange();

        assertEquals("change 25", lastElement);

        lastElement = (String) aLogEntry.removeChange(25);

        assertEquals("change 25", lastElement);

        int s = 13;
        while (aLogEntry.readChangesCounter() > 0) {
            assertEquals(aLogEntry.readLastChange(), "new change " + s);
            aLogEntry.removeChange(s);
            s--;
        }
    }

}
