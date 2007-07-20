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
import java.util.Map;

import junit.framework.TestCase;
import br.unicamp.treplica.ProcessId;
import br.unicamp.treplica.TreplicaException;
import br.unicamp.treplica.common.Message;
import br.unicamp.treplica.common.TestProcessId;
import br.unicamp.treplica.common.TestTransport;
import br.unicamp.treplica.common.Transport;
import br.unicamp.treplica.paxos.Acceptor;
import br.unicamp.treplica.paxos.BallotNumber;
import br.unicamp.treplica.paxos.Ledger;
import br.unicamp.treplica.paxos.PaxosMessage;
import br.unicamp.treplica.paxos.Proposal;
import br.unicamp.treplica.paxos.Vote;

public class PaxosAcceptorTest extends TestCase {

    protected void setUp() {
    }

    /*
     * Sends several ballots to test the receive of next ballot messages.
     * First b2 is sent, with a last vote response. Then b1 and b2 again,
     * both are ignored. Finally b3 also triggers a last vote response,
     * but this time with a non null prev vote.
     */
    public void testNextBallot() throws TreplicaException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        BallotNumber b1 = l.generateNextClassicBallotNumber();
        BallotNumber b2 = l.generateNextClassicBallotNumber();
        BallotNumber b3 = l.generateNextClassicBallotNumber();
        Acceptor acceptor = new Acceptor(t, l);
        
        PaxosMessage m = new PaxosMessage(PaxosMessage.NEXT_BALLOT, 0, b2,
                                          null, null);
        acceptor.processMessage(m, t.getId());
        Message reply = t.receiveMessage();
        assertEquals(t.getId(), reply.getSender());
        m = (PaxosMessage) reply.getPayload();
        assertEquals(PaxosMessage.LAST_VOTE, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertEquals(b2, m.getBallotNumber());
        assertNull(m.getVote());
        assertNull(m.getProposal());

        m = new PaxosMessage(PaxosMessage.NEXT_BALLOT, 0, b1,
                             null, null);
        acceptor.processMessage(m, t.getId());
        m = new PaxosMessage(PaxosMessage.NEXT_BALLOT, 0, b2,
                             null, null);
        acceptor.processMessage(m, t.getId());
        assertNull(t.receiveMessage());
        
        Proposal p = new Proposal(new TestProcessId(2), 1, new Integer(666));
        Vote v = new Vote(b2, p);
        l.setPrevVote(0, v);
        
        m = new PaxosMessage(PaxosMessage.NEXT_BALLOT, 0, b3,
                             null, null);
        acceptor.processMessage(m, t.getId());
        m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.LAST_VOTE, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertEquals(b3, m.getBallotNumber());
        assertEquals(v, m.getVote());
        assertNull(m.getProposal());

        assertEquals(b3, l.getNextBallot(0));
    }

    /*
     * Sends two ballots from different processes to test the larger ballot
     * message. First b2 is sent, with a last vote response, then
     * b1 triggers a larger ballot response.
     */
    public void testNextBallotLargerBallot() throws TreplicaException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        Acceptor acceptor = new Acceptor(t, l);
        ProcessId p1 = new TestProcessId(1);
        ProcessId p2 = new TestProcessId(2);
        BallotNumber b1 = new BallotNumber(p1, 5);
        BallotNumber b2 = new BallotNumber(p2, 23);

        PaxosMessage m = new PaxosMessage(PaxosMessage.NEXT_BALLOT, 0, b2,
                                          null, null);
        acceptor.processMessage(m, p2);
        Message reply = t.receiveMessage();
        assertEquals(t.getId(), reply.getSender());
        m = (PaxosMessage) reply.getPayload();
        assertEquals(PaxosMessage.LAST_VOTE, m.getType());

        m = new PaxosMessage(PaxosMessage.NEXT_BALLOT, 0, b1, null, null);
        acceptor.processMessage(m, t.getId());
        reply = t.receiveMessage();
        assertEquals(t.getId(), reply.getSender());
        m = (PaxosMessage) reply.getPayload();
        assertEquals(PaxosMessage.LARGER_BALLOT, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertEquals(b2, m.getBallotNumber());
        assertNull(m.getVote());
        assertNull(m.getProposal());
        
        assertEquals(b2, l.getNextBallot(0));
    }
    
    /*
     * For a given ledger, check if the last vote inactive message
     * is correct for different starting decrees. After that, send two
     * next ballots to see if the last vote promise is upheld. Finally,
     * send two next ballot inactives to further check the promises not
     * to vote. 
     */
    public void testNextBallotInactive() throws TreplicaException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        BallotNumber b1 = l.generateNextFastBallotNumber();
        BallotNumber b2 = l.generateNextClassicBallotNumber();
        BallotNumber b3 = l.generateNextFastBallotNumber();
        BallotNumber b4 = l.generateNextClassicBallotNumber();
        BallotNumber b5 = l.generateNextFastBallotNumber();
        BallotNumber b6 = l.generateNextFastBallotNumber();
        BallotNumber b7 = l.generateNextClassicBallotNumber();
        Proposal p1 = new Proposal(new TestProcessId(1), 1, new Integer(666));
        Proposal p2 = new Proposal(new TestProcessId(1), 2, new Integer(42));
        Vote v = new Vote(b1, p2);
        l.write(0, p1);
        l.setNextBallot(2, b1);
        l.setPrevVote(2, v);
        l.setNextBallot(3, b2);
        l.setNextBallot(5, b7);
        Acceptor acceptor = new Acceptor(t, l);
        
        PaxosMessage m = new PaxosMessage(PaxosMessage.NEXT_BALLOT_INACTIVE,
                0, b3, null, null);
        acceptor.processMessage(m, t.getId());
        Message reply = t.receiveMessage();
        assertEquals(t.getId(), reply.getSender());
        m = (PaxosMessage) reply.getPayload();
        assertEquals(PaxosMessage.LAST_VOTE_INACTIVE, m.getType());
        assertEquals(Ledger.NULL_COUNTER, m.getDecreeNumber());
        assertEquals(b3, m.getBallotNumber());
        assertNull(m.getVote());
        assertNull(m.getProposal());
        Map extraData = m.getExtraData();
        List messages = (List) extraData.get(PaxosMessage.EXTRA_MESSAGES);
        assertEquals(3, messages.size());
        m = (PaxosMessage) messages.get(0);
        assertEquals(PaxosMessage.SUCCESS, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertNull(m.getBallotNumber());
        assertNull(m.getVote());
        assertEquals(p1, m.getProposal());
        m = (PaxosMessage) messages.get(1);
        assertEquals(PaxosMessage.LAST_VOTE, m.getType());
        assertEquals(2, m.getDecreeNumber());
        assertEquals(b3, m.getBallotNumber());
        assertEquals(v, m.getVote());
        assertNull(m.getProposal());
        m = (PaxosMessage) messages.get(2);
        assertEquals(PaxosMessage.LAST_VOTE, m.getType());
        assertEquals(3, m.getDecreeNumber());
        assertEquals(b3, m.getBallotNumber());
        assertNull(m.getVote());
        assertNull(m.getProposal());
        assertEquals(b3, l.getInactiveNextBallot());
        
        m = new PaxosMessage(PaxosMessage.NEXT_BALLOT_INACTIVE, 2, b4, null, null);
        acceptor.processMessage(m, t.getId());
        m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.LAST_VOTE_INACTIVE, m.getType());
        assertEquals(Ledger.NULL_COUNTER, m.getDecreeNumber());
        assertEquals(b4, m.getBallotNumber());
        assertNull(m.getVote());
        assertNull(m.getProposal());
        extraData = m.getExtraData();
        messages = (List) extraData.get(PaxosMessage.EXTRA_MESSAGES);
        assertEquals(2, messages.size());
        m = (PaxosMessage) messages.get(0);
        assertEquals(PaxosMessage.LAST_VOTE, m.getType());
        assertEquals(2, m.getDecreeNumber());
        m = (PaxosMessage) messages.get(1);
        assertEquals(PaxosMessage.LAST_VOTE, m.getType());
        assertEquals(3, m.getDecreeNumber());
        assertEquals(b4, l.getInactiveNextBallot());

        m = new PaxosMessage(PaxosMessage.NEXT_BALLOT_INACTIVE, 4, b5, null, null);
        acceptor.processMessage(m, t.getId());
        m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.LAST_VOTE_INACTIVE, m.getType());
        assertEquals(Ledger.NULL_COUNTER, m.getDecreeNumber());
        assertEquals(b5, m.getBallotNumber());
        assertNull(m.getVote());
        assertNull(m.getProposal());
        extraData = m.getExtraData();
        messages = (List) extraData.get(PaxosMessage.EXTRA_MESSAGES);
        assertEquals(0, messages.size());
        assertEquals(b5, l.getInactiveNextBallot());

        m = new PaxosMessage(PaxosMessage.NEXT_BALLOT, 1, b3,
                             null, null);
        acceptor.processMessage(m, t.getId());
        assertNull(t.receiveMessage());
        
        m = new PaxosMessage(PaxosMessage.NEXT_BALLOT_INACTIVE,
                0, b1, null, null);
        acceptor.processMessage(m, t.getId());
        assertNull(t.receiveMessage());
        m = new PaxosMessage(PaxosMessage.NEXT_BALLOT_INACTIVE,
                3, b6, null, null);
        acceptor.processMessage(m, t.getId());
        m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.LAST_VOTE_INACTIVE, m.getType());
        assertEquals(Ledger.NULL_COUNTER, m.getDecreeNumber());
        assertEquals(b6, m.getBallotNumber());
        assertNull(m.getVote());
        assertNull(m.getProposal());
    }
    
    /*
     * Sends two next ballot inactive from different processes to test the
     * larger ballot message. First b2 is sent, with a last vote inactive
     * response containing a larger ballot, then b1 triggers a larger ballot
     * response.
     */
    public void testNextBallotInactiveLargerBallot() throws TreplicaException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        ProcessId p1 = new TestProcessId(1);
        ProcessId p2 = new TestProcessId(2);
        BallotNumber b1 = new BallotNumber(p1, 5, true);
        BallotNumber b2 = new BallotNumber(p2, 23, true);
        BallotNumber b3 = new BallotNumber(p1, 42, true);
        l.setNextBallot(5, b3);
        Acceptor acceptor = new Acceptor(t, l);

        PaxosMessage m = new PaxosMessage(PaxosMessage.NEXT_BALLOT_INACTIVE,
                                          0, b2, null, null);
        acceptor.processMessage(m, p2);
        Message reply = t.receiveMessage();
        assertEquals(t.getId(), reply.getSender());
        m = (PaxosMessage) reply.getPayload();
        assertEquals(PaxosMessage.LAST_VOTE_INACTIVE, m.getType());
        assertEquals(b2, m.getBallotNumber());
        Map extraData = m.getExtraData();
        List messages = (List) extraData.get(PaxosMessage.EXTRA_MESSAGES);
        assertEquals(1, messages.size());
        m = (PaxosMessage) messages.get(0);
        assertEquals(PaxosMessage.LARGER_BALLOT, m.getType());
        assertEquals(5, m.getDecreeNumber());
        assertEquals(b3, m.getBallotNumber());
        assertNull(m.getVote());
        assertNull(m.getProposal());

        m = new PaxosMessage(PaxosMessage.NEXT_BALLOT_INACTIVE, 0, b1, null, null);
        acceptor.processMessage(m, t.getId());
        reply = t.receiveMessage();
        assertEquals(t.getId(), reply.getSender());
        m = (PaxosMessage) reply.getPayload();
        assertEquals(PaxosMessage.LARGER_BALLOT, m.getType());
        assertEquals(Ledger.NULL_COUNTER, m.getDecreeNumber());
        assertEquals(b2, m.getBallotNumber());
        assertNull(m.getVote());
        assertNull(m.getProposal());
        
        assertEquals(b2, l.getInactiveNextBallot());
    }
    
    
    /*
     * Using a properly initiated ledger, this test sends begin
     * ballot messages and expects the correct answers. For decree
     * 0 two conflicting begin ballot messages are sent and just the
     * first should be answered. Then both decrees 0 and 1 receive
     * a begin ballot message with a ballot number larger than the
     * next ballot promise. In both cases a voted message is sent.
     * Finally a begin ballot message with a smaller ballot number is
     * sent and ignored. 
     */
    public void testBeginBallot() throws TreplicaException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        BallotNumber b1 = l.generateNextFastBallotNumber();
        BallotNumber b2 = l.generateNextClassicBallotNumber();
        l.setInactiveNextBallot(b1);
        Acceptor acceptor = new Acceptor(t, l);
        Proposal p1 = new Proposal(new TestProcessId(2), 1, new Integer(666));
        Proposal p2 = new Proposal(new TestProcessId(3), 1, new Integer(42));
        
        PaxosMessage m = new PaxosMessage(PaxosMessage.BEGIN_BALLOT, 0, b1,
                                          null, p1);
        acceptor.processMessage(m, new TestProcessId(2));
        Message reply = t.receiveMessage();
        assertEquals(t.getId(), reply.getSender());
        m = (PaxosMessage) reply.getPayload();
        assertEquals(PaxosMessage.VOTED, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertEquals(b1, m.getBallotNumber());
        assertNull(m.getVote());
        assertEquals(p1, m.getProposal());

        m = new PaxosMessage(PaxosMessage.BEGIN_BALLOT, 0, b1, null, p2);
        acceptor.processMessage(m, new TestProcessId(3));
        assertNull(t.receiveMessage());
        assertEquals(b1, l.getNextBallot(0));
        assertEquals(b1, l.getPrevVote(0).getBallotNumber());
        assertEquals(p1, l.getPrevVote(0).getProposal());
        
        m = new PaxosMessage(PaxosMessage.BEGIN_BALLOT, 0, b2, null, p1);
        acceptor.processMessage(m, new TestProcessId(4));
        m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.VOTED, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertEquals(b2, m.getBallotNumber());
        assertNull(m.getVote());
        assertEquals(p1, m.getProposal());
        assertEquals(b2, l.getNextBallot(0));
        assertEquals(b2, l.getPrevVote(0).getBallotNumber());
        assertEquals(p1, l.getPrevVote(0).getProposal());
        
        m = new PaxosMessage(PaxosMessage.BEGIN_BALLOT, 1, b2, null, p2);
        acceptor.processMessage(m, new TestProcessId(4));
        m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.VOTED, m.getType());
        assertEquals(1, m.getDecreeNumber());
        assertEquals(b2, m.getBallotNumber());
        assertNull(m.getVote());
        assertEquals(p2, m.getProposal());
        
        m = new PaxosMessage(PaxosMessage.BEGIN_BALLOT, 1, b1, null, p1);
        acceptor.processMessage(m, new TestProcessId(5));
        m = (PaxosMessage) t.receiveMessage().getPayload();
        assertEquals(PaxosMessage.LARGER_BALLOT, m.getType());
        assertEquals(1, m.getDecreeNumber());
        assertEquals(b2, m.getBallotNumber());
        assertNull(m.getVote());
        assertNull(m.getProposal());
        assertEquals(b2, l.getNextBallot(1));
        assertEquals(b2, l.getPrevVote(1).getBallotNumber());
        assertEquals(p2, l.getPrevVote(1).getProposal());
    }
    
    /*
     * This test sends a begin ballot message when no next ballot was
     * received.
     */
    public void testBeginBallotNullNextBallot() throws TreplicaException {
        Transport t = new TestTransport();
        Ledger l = new Ledger(t.getId());
        BallotNumber b = l.generateNextFastBallotNumber();
        Acceptor acceptor = new Acceptor(t, l);
        Proposal p = new Proposal(new TestProcessId(2), 1, new Integer(666));
        
        PaxosMessage m = new PaxosMessage(PaxosMessage.BEGIN_BALLOT, 0, b,
                                          null, p);
        acceptor.processMessage(m, new TestProcessId(2));
        Message reply = t.receiveMessage();
        assertEquals(t.getId(), reply.getSender());
        m = (PaxosMessage) reply.getPayload();
        assertEquals(PaxosMessage.VOTED, m.getType());
        assertEquals(0, m.getDecreeNumber());
        assertEquals(b, m.getBallotNumber());
        assertNull(m.getVote());
        assertEquals(p, m.getProposal());
        assertEquals(b, l.getNextBallot(0));
        assertEquals(b, l.getPrevVote(0).getBallotNumber());
        assertEquals(p, l.getPrevVote(0).getProposal());
    }
}
