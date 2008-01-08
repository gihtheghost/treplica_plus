/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2007 Gustavo Maciel Dias Vieira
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

import java.util.List;

import junit.framework.TestCase;
import br.unicamp.treplica.PersistentQueue;
import br.unicamp.treplica.TreplicaException;
import br.unicamp.treplica.common.Message;
import br.unicamp.treplica.common.TestTransport;

public class PaxosPersistentQueueTest extends TestCase {

    protected void setUp() {
    }

    public void testClassic() throws InterruptedException, TreplicaException {
        TestTransport t = new TestTransport();
        PersistentQueue paxos = new PaxosPersistentQueue(20, 1, false, t);
        Thread.sleep(25);
        paxos.sendMessage("hello");
        assertEquals("hello", paxos.receiveMessage());
        List memory = t.getMemory();
        assertEquals(5, memory.size());
        PaxosMessage m = (PaxosMessage) ((Message) memory.get(0)).getPayload();
        assertEquals(PaxosMessage.NEXT_BALLOT_INACTIVE, m.getType());
        m = (PaxosMessage) ((Message) memory.get(1)).getPayload();
        assertEquals(PaxosMessage.LAST_VOTE_INACTIVE, m.getType());
        m = (PaxosMessage) ((Message) memory.get(2)).getPayload();
        assertEquals(PaxosMessage.PASS, m.getType());
        m = (PaxosMessage) ((Message) memory.get(3)).getPayload();
        assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
        m = (PaxosMessage) ((Message) memory.get(4)).getPayload();
        assertEquals(PaxosMessage.VOTED, m.getType());
    }

    public void testFast() throws InterruptedException, TreplicaException {
        TestTransport t = new TestTransport();
        PersistentQueue paxos = new PaxosPersistentQueue(20, 1, true, t);
        Thread.sleep(25);
        paxos.sendMessage("hello");
        assertEquals("hello", paxos.receiveMessage());
        List memory = t.getMemory();
        assertEquals(5, memory.size());
        PaxosMessage m = (PaxosMessage) ((Message) memory.get(0)).getPayload();
        assertEquals(PaxosMessage.NEXT_BALLOT_INACTIVE, m.getType());
        m = (PaxosMessage) ((Message) memory.get(1)).getPayload();
        assertEquals(PaxosMessage.LAST_VOTE_INACTIVE, m.getType());
        m = (PaxosMessage) ((Message) memory.get(2)).getPayload();
        assertEquals(PaxosMessage.ANY, m.getType());
        m = (PaxosMessage) ((Message) memory.get(3)).getPayload();
        assertEquals(PaxosMessage.BEGIN_BALLOT, m.getType());
        m = (PaxosMessage) ((Message) memory.get(4)).getPayload();
        assertEquals(PaxosMessage.VOTED, m.getType());
    }
}
