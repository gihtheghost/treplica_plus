/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2008 Gustavo Maciel Dias Vieira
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

package br.unicamp.treplica.paxos;

import java.io.IOException;

import junit.framework.TestCase;
import br.unicamp.treplica.PersistentQueue;
import br.unicamp.treplica.TreplicaException;
import br.unicamp.treplica.TreplicaTestUtil;
import br.unicamp.treplica.common.Marshall;
import br.unicamp.treplica.common.TestProcessId;
import br.unicamp.treplica.common.TestTransport;
import br.unicamp.treplica.paxos.ledger.Ledger;

public class PaxosPersistentQueueTest extends TestCase {

    private String testDir;
    
    protected void setUp() throws IOException {
        testDir = TreplicaTestUtil.createTestDirectory();
        assertNotNull(testDir);
    }
    
    protected void tearDown() {
        assertTrue(TreplicaTestUtil.removeDirectory(testDir));
    }

    public void testClassic() throws TreplicaException {
        TestTransport t = new TestTransport();
        PersistentQueue paxos = 
            new PaxosPersistentQueue(20, 1, false, t, testDir);
        paxos.sendMessage("hello1");
        paxos.sendMessage("hello2");
        assertEquals("hello1", paxos.receiveMessage());
        assertEquals("hello2", paxos.receiveMessage());
        paxos.sendMessage("hello3");
        paxos.sendMessage("hello4");
        assertEquals("hello3", paxos.receiveMessage());
        assertEquals("hello4", paxos.receiveMessage());
    }

    public void testFast() throws TreplicaException {
        TestTransport t = new TestTransport();
        PersistentQueue paxos = 
            new PaxosPersistentQueue(20, 1, true, t, testDir);
        paxos.sendMessage("hello1");
        paxos.sendMessage("hello2");
        assertEquals("hello1", paxos.receiveMessage());
        assertEquals("hello2", paxos.receiveMessage());
        paxos.sendMessage("hello3");
        paxos.sendMessage("hello4");
        assertEquals("hello3", paxos.receiveMessage());
        assertEquals("hello4", paxos.receiveMessage());
    }
    
    public void testRecoveryNoCheckpoints() throws TreplicaException {
        TestTransport t = new TestTransport();
        Scribe scribe = new DiskScribe(new TestProcessId(10), testDir);
        Ledger ledger = scribe.getLedger();
        ledger.write(0, new Proposal(t.getId(), 0, Marshall.marshall("hello1")));
        ledger.write(1, new Proposal(t.getId(), 1, Marshall.marshall("hello2")));
        scribe.writeChanges(scribe.flushChanges());
        PersistentQueue paxos = 
            new PaxosPersistentQueue(20, 1, true, t, testDir);
        paxos.sendMessage("hello3");
        assertEquals("hello1", paxos.receiveMessage());
        assertEquals("hello2", paxos.receiveMessage());
        paxos.sendMessage("hello4");
        assertEquals("hello3", paxos.receiveMessage());
        assertEquals("hello4", paxos.receiveMessage());
    }
}
