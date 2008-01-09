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

import java.util.List;

import junit.framework.TestCase;
import br.unicamp.treplica.PersistentQueue;
import br.unicamp.treplica.TreplicaException;
import br.unicamp.treplica.common.Message;
import br.unicamp.treplica.common.TestTransport;

public class PaxosPersistentQueueTest extends TestCase {

    protected void setUp() {
    }

    public void testElectionPing() throws InterruptedException {
        TestTransport t = new TestTransport();
        new PaxosPersistentQueue(10, 1, false, t);
        Thread.sleep(20);
        List messages = t.getMemory();
        assertTrue(messages.size() > 2);
        System.out.println(messages.size());
        PaxosMessage m = (PaxosMessage) ((Message) messages.get(2)).getPayload();
        assertEquals(PaxosMessage.LEADER, m.getType());
    }

    public void testClassic() throws TreplicaException {
        TestTransport t = new TestTransport();
        PersistentQueue paxos = new PaxosPersistentQueue(20, 1, false, t);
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
        PersistentQueue paxos = new PaxosPersistentQueue(20, 1, true, t);
        paxos.sendMessage("hello1");
        paxos.sendMessage("hello2");
        assertEquals("hello1", paxos.receiveMessage());
        assertEquals("hello2", paxos.receiveMessage());
        paxos.sendMessage("hello3");
        paxos.sendMessage("hello4");
        assertEquals("hello3", paxos.receiveMessage());
        assertEquals("hello4", paxos.receiveMessage());
    }
}
