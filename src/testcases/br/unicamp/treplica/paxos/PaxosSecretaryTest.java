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

import java.util.LinkedList;

import junit.framework.TestCase;
import br.unicamp.treplica.TreplicaException;
import br.unicamp.treplica.TreplicaTestUtil;
import br.unicamp.treplica.common.TestProcessId;
import br.unicamp.treplica.common.TestTransport;
import br.unicamp.treplica.paxos.ledger.Ledger;

public class PaxosSecretaryTest extends TestCase {

    private TestTransport t;
    private LinkedList q;
    private Secretary s;
    private String testDir;
    private Scribe scribe;

    protected void setUp() throws Exception {
        t = new TestTransport();
        q = new LinkedList();
        s = new Secretary(t, q);
        testDir = TreplicaTestUtil.createTestDirectory();
        assertNotNull(testDir);
        scribe = new DiskScribe(new TestProcessId(10), testDir);
    }

    protected void tearDown() {
        assertTrue(TreplicaTestUtil.removeDirectory(testDir));
    }
    
    public void testMessages() throws TreplicaException {
        s.queueMessage("hello1");
        s.queueMessage("hello2", new TestProcessId(2));
        assertNull(t.popMemory());
        s.flush(scribe);
        assertEquals("hello1", t.popMemory().getPayload());
        assertEquals("hello2", t.popMemory().getPayload());
        assertNull(t.popMemory());
        assertNull(q.peekFirst());
    }

    public void testDeliveries() throws TreplicaException {
        s.queueDelivery("hello1");
        s.queueDelivery("hello2");
        assertNull(q.peekFirst());
        s.flush(scribe);
        assertEquals("hello1", q.removeFirst());
        assertEquals("hello2", q.removeFirst());
        assertNull(q.peekFirst());
        assertNull(t.popMemory());
    }

    public void testLedger() throws Exception {
        Ledger ledger = scribe.getLedger();
        BallotNumber ballot = ledger.generateNextFastBallotNumber();
        ledger.setInactiveLastTried(ballot);
        
        Scribe probe = new DiskScribe(new TestProcessId(10), testDir);
        ledger = probe.getLedger();
        assertNull(ledger.getInactiveLastTried());
        s.flush(scribe);
        probe = new DiskScribe(new TestProcessId(10), testDir);
        ledger = probe.getLedger();
        assertEquals(ballot, ledger.getInactiveLastTried());
        assertNull(t.popMemory());
        assertNull(q.peekFirst());
    }

    public void testAll() throws Exception {
        Ledger ledger = scribe.getLedger();
        BallotNumber ballot = ledger.generateNextFastBallotNumber();
        ledger.setInactiveLastTried(ballot);
        s.queueMessage("send");
        s.queueDelivery("delivery");
        
        Scribe probe = new DiskScribe(new TestProcessId(10), testDir);
        ledger = probe.getLedger();
        assertNull(ledger.getInactiveLastTried());
        assertNull(t.popMemory());
        assertNull(q.peekFirst());
        s.flush(scribe);
        probe = new DiskScribe(new TestProcessId(10), testDir);
        ledger = probe.getLedger();
        assertEquals(ballot, ledger.getInactiveLastTried());
        assertEquals("send", t.popMemory().getPayload());
        assertEquals("delivery", q.removeFirst());
    }

}
