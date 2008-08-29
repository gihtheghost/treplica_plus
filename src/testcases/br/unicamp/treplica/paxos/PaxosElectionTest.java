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

import junit.framework.TestCase;
import br.unicamp.treplica.TestStateManager;
import br.unicamp.treplica.TreplicaException;
import br.unicamp.treplica.common.Message;
import br.unicamp.treplica.common.TestChangeLog;
import br.unicamp.treplica.common.TestTransport;
import br.unicamp.treplica.paxos.ledger.Ledger;

public class PaxosElectionTest extends TestCase {

    private TestTransport t;
    private Secretary s;
    private Client ec;
    private Election e;
    
    @Override
    protected void setUp() throws TreplicaException {
        t = new TestTransport();
        s = new Secretary(new TestChangeLog(), t, null);
        s.bind(10, new TestStateManager());
        ec = new Client();
        e = new Election(s, 10, ec);
    }

    public void testSingleLeader()
            throws InterruptedException, TreplicaException {
        assertFalse(e.knowsLeader());
        Thread.sleep(15);
        e.processTick();
        assertTrue(e.knowsLeader());
        assertEquals(s.getPaxosId(), e.getLeader());
        assertEquals(1, ec.counter);
    }

    public void testElectionPing()
            throws InterruptedException, TreplicaException {
        Thread.sleep(15);
        e.processTick();
        Thread.sleep(15);
        e.processTick();
        s.synchronousFlush();
        Message m = t.popMemory();
        assertEquals(e.getLeader(), 
                     ((PaxosMessage) m.getPayload()).getSender());
        assertEquals(PaxosMessage.LEADER, 
                     ((PaxosMessage) m.getPayload()).getType());
        assertEquals(1, ec.counter);
    }
    
    public void testNewLeader()
            throws InterruptedException, TreplicaException {
        int leader = 15;
        e.processMessage(new PaxosMessage(leader, PaxosMessage.LEADER, 
                Ledger.NULL_COUNTER, null, null, null));
        assertTrue(e.knowsLeader());
        assertEquals(leader, e.getLeader());
        Thread.sleep(15);
        e.processTick();
        assertTrue(e.knowsLeader());
        assertEquals(s.getPaxosId(), e.getLeader());
        e.processMessage(new PaxosMessage(leader, PaxosMessage.LEADER, 
                Ledger.NULL_COUNTER, null, null, null));
        assertTrue(e.knowsLeader());
        assertEquals(leader, e.getLeader());
        assertEquals(3, ec.counter);
    }

    public void testNewFollower()
            throws InterruptedException, TreplicaException {
        int follower = 5;
        e.processMessage(new PaxosMessage(follower, PaxosMessage.LEADER, 
                Ledger.NULL_COUNTER, null, null, null));
        assertFalse(e.knowsLeader());
        Thread.sleep(15);
        e.processTick();
        e.processMessage(new PaxosMessage(follower, PaxosMessage.LEADER, 
                Ledger.NULL_COUNTER, null, null, null));
        assertTrue(e.knowsLeader());
        assertEquals(s.getPaxosId(), e.getLeader());
        assertEquals(1, ec.counter);
    }
    
    public class Client implements ElectionClient {
        public int counter = 0;
        public void leaderChange(int newLeader) {
            counter++;
        }
    }
}
