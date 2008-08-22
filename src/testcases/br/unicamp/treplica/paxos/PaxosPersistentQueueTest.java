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
import br.unicamp.treplica.TestStateManager;
import br.unicamp.treplica.TreplicaException;
import br.unicamp.treplica.TreplicaTestUtil;
import br.unicamp.treplica.common.DiskChangeLog;
import br.unicamp.treplica.common.Marshall;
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
        paxos.bind(new TestStateManager());
        paxos.enqueue("hello1");
        paxos.enqueue("hello2");
        assertEquals("hello1", paxos.dequeue());
        assertEquals("hello2", paxos.dequeue());
        paxos.enqueue("hello3");
        paxos.enqueue("hello4");
        assertEquals("hello3", paxos.dequeue());
        assertEquals("hello4", paxos.dequeue());
    }

    public void testFast() throws TreplicaException {
        TestTransport t = new TestTransport();
        PersistentQueue paxos = 
            new PaxosPersistentQueue(20, 1, true, t, testDir);
        paxos.bind(new TestStateManager());
        paxos.enqueue("hello1");
        paxos.enqueue("hello2");
        assertEquals("hello1", paxos.dequeue());
        assertEquals("hello2", paxos.dequeue());
        paxos.enqueue("hello3");
        paxos.enqueue("hello4");
        assertEquals("hello3", paxos.dequeue());
        assertEquals("hello4", paxos.dequeue());
    }
    
    public void testNull() throws TreplicaException {
        TestTransport t = new TestTransport();
        PersistentQueue paxos = 
            new PaxosPersistentQueue(20, 1, true, t, testDir);
        paxos.bind(new TestStateManager());
        paxos.enqueue(null);
        assertNull(paxos.dequeue());
    }
    
    public void testRecoveryNoCheckpoints() throws TreplicaException {
        TestTransport t = new TestTransport();
        Secretary secretary = new Secretary(new DiskChangeLog(testDir),
                null, null);
        secretary.bind(10, new TestStateManager());
        Ledger ledger = secretary.getLedger();
        ledger.write(0, new Proposal(0, 
                new byte[][] { Marshall.marshall("hello1") }));
        ledger.write(1, new Proposal(1, 
                new byte[][] { Marshall.marshall("hello2") }));
        secretary.synchronousFlush();
        PersistentQueue paxos = 
            new PaxosPersistentQueue(20, 1, true, t, testDir);
        paxos.bind(new TestStateManager());
        paxos.enqueue("hello3");
        assertEquals("hello1", paxos.dequeue());
        assertEquals("hello2", paxos.dequeue());
        paxos.enqueue("hello4");
        assertEquals("hello3", paxos.dequeue());
        assertEquals("hello4", paxos.dequeue());
    }
}
