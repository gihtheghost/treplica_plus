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

import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;

import br.unicamp.treplica.ProcessId;
import br.unicamp.treplica.TreplicaIOException;
import br.unicamp.treplica.TreplicaSerializationException;
import br.unicamp.treplica.common.Transport;


/**
 * This class implements the coordinator abstraction of Paxos. The coordinator
 * role is performed by the leader and it has the responsability of
 * conducting all ballots. It also advertises the result of old ballots
 * to processes (double acting as distinct learner). <p>
 * 
 * FIXME: Revise message recipients.
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class Coordinator {
    
    private static final int ACTIVE     = 0;
    private static final int INACTIVE   = 1;
    private static final int ACTIVATING = 2;

    private int state;
    private Transport transport;
    private Ledger ledger;
    private int classicMajority;
    private int fastMajority;
    private int roundtrip;
    private HashMap ballots;
    private HashMap activationAnswers;
    private long activationTimestamp;
    private boolean useFast;
    
    /**
     * Creates a coordinator that sends messages through the provided
     * transport and uses the provided ledger. A coordinator also needs
     * to know the number of processes that stablish a majority,
     * how long it should wait for replies from other processes and if it
     * should create fast ballots. <p>
     * 
     * @param transport the transport to send messages.
     * @param ledger the ledger.
     * @param classicMajority the number of processes that stablish a classic
     *                        Paxos majority.
     * @param fastMajority the number of processes that stablish a fast
     *                     Paxos majority.
     * @param roundtrip the time to wait for replies from the other processes.
     * @param useFast indicates if this coordinator will start fast ballots.
     */
    public Coordinator(Transport transport, Ledger ledger, int classicMajority,
            int fastMajority, int roundtrip, boolean useFast) {
        state = INACTIVE;
        this.transport = transport;
        this.ledger = ledger;
        this.classicMajority = classicMajority;
        this.fastMajority = fastMajority;
        this.roundtrip = roundtrip;
        this.useFast = useFast;
    }
    
    /**
     * Activates this coordinator. This method should be called whenever this
     * process becomes a leader. <p>
     * 
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    public void activate()
            throws TreplicaIOException, TreplicaSerializationException {
        if (state == INACTIVE) {
            activationTimestamp = 0;
            startActivation();
            state = ACTIVATING;
        }
    }
    
    /**
     * Deactivates this coordinator. This method should be called whenever this
     * process stops being a leader. <p>
     */
    public void deactivate() {
        state = INACTIVE;
    }
    
    /**
     * Processes a coordinator message received by the protocol. <p>
     * 
     * @param message the message received.
     * @param sender the message sender.
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    public void processMessage(PaxosMessage message, ProcessId sender)
            throws TreplicaIOException, TreplicaSerializationException {
        if (state == ACTIVE) {
            switch (message.getType()) {
            case PaxosMessage.PASS:
                processPass(message);
                break;
            case PaxosMessage.LAST_VOTE:
                processLastVote(message, sender);
                break;
            case PaxosMessage.LARGER_BALLOT:
                processLargerBallot(message);
                break;
            }
        } else if (state == ACTIVATING) {
            switch (message.getType()) {
            case PaxosMessage.LAST_VOTE_INACTIVE:
                processLastVoteInactive(message, sender);
                break;
            case PaxosMessage.LARGER_BALLOT:
                processLargerBallot(message);
                break;
            }
        }
    }

    /**
     * Processes a <code>PaxosMessage.PASS</code> message received by the
     * coordinator. <p>
     * 
     * When asking for a proposal to pass, the sender of a PASS message
     * sets the desired decree number. This happens to allow the sender
     * to discover if its proposal was actually passed without requiring
     * retransmission of the PASS message. If the requested decree number
     * is already taken a SUCCESS message is sent if it is decided, or
     * it is ignored if it is active but undecided. If the requested
     * decree number is free (inactive) a BEGIN_BALLOT message is sent
     * to start the final phase of the protocol. <p>
     * 
     * @param message the message received.
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    private void processPass(PaxosMessage message)
            throws TreplicaIOException, TreplicaSerializationException {
        long decreeNumber = message.getDecreeNumber();
        if (ledger.isDecided(decreeNumber)) {
            PaxosMessage reply =
                new PaxosMessage(PaxosMessage.SUCCESS, decreeNumber,
                                 null, null, ledger.read(decreeNumber));
            transport.sendMessage(reply);
        } else {
            CoordinatorBallot ballot = 
                (CoordinatorBallot) ballots.get(new Long(decreeNumber));
            if (ballot == null) {
                BallotNumber ballotNumber = message.getBallotNumber();
                if (ballotNumber != null && ballotNumber.compareTo(
                        ledger.getInactiveLastTried()) >= 0) {
                    startCompleteBallot(decreeNumber, message.getProposal());
                } else {
                    startPresetBallot(decreeNumber, message.getProposal());
                }
            }
        }
    }

    /**
     * Starts a ballot with the same ballot number this coordinator used for
     * activation. At least a majority of processes has agreed to vote in
     * this ballot number, so this ballot starts in the PENDING_SUCCESS state. 
     * 
     * @param decreeNumber the decree number of the ballot.
     * @param proposal the proposal to be voted.
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    private void startPresetBallot(long decreeNumber, Proposal proposal)
            throws TreplicaIOException, TreplicaSerializationException {
        BallotNumber ballotNumber = ledger.getLastTried(decreeNumber);
        CoordinatorBallot ballot = 
            new CoordinatorBallot(CoordinatorBallot.PENDING_SUCCESS, proposal);
        ballots.put(new Long(decreeNumber), ballot);
        PaxosMessage reply =
            new PaxosMessage(PaxosMessage.BEGIN_BALLOT, decreeNumber,
                             ballotNumber, null, proposal);
        transport.sendMessage(reply);
    }

    /**
     * Starts a ballot from scratch, using a new ballot number larger than any
     * other this coordinator has used. Even when using fast ballots, the
     * ballot created by this method is always classic, as a complete ballot
     * starts by asking last votes for a majority. 
     * 
     * @param decreeNumber the decree number of the ballot.
     * @param proposal the proposal to be voted.
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    private void startCompleteBallot(long decreeNumber, Proposal proposal)
            throws TreplicaIOException, TreplicaSerializationException {
        BallotNumber ballotNumber = ledger.generateNextClassicBallotNumber();
        ledger.setLastTried(decreeNumber, ballotNumber);
        CoordinatorBallot ballot =
            new CoordinatorBallot(CoordinatorBallot.WAITING_LAST_VOTE, proposal);
        ballots.put(new Long(decreeNumber), ballot);
        PaxosMessage reply =
            new PaxosMessage(PaxosMessage.NEXT_BALLOT, decreeNumber,
                             ballotNumber, null, null);
        transport.sendMessage(reply);
    }

    /**
     * Processes a <code>PaxosMessage.LAST_VOTE</code> message received by the
     * coordinator. Messages referring to an inexistant ballot or to the wrong
     * ballot number are ignored. <p>
     * 
     * @param message the message received.
     * @param sender the message sender.
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    private void processLastVote(PaxosMessage message, ProcessId sender) 
            throws TreplicaIOException, TreplicaSerializationException {
        long decreeNumber = message.getDecreeNumber();
        BallotNumber ballotNumber = ledger.getLastTried(decreeNumber);
        if (ballotNumber.equals(message.getBallotNumber())) {
            CoordinatorBallot ballot = 
                (CoordinatorBallot) ballots.get(new Long(decreeNumber));
            if (ballot != null &&
                ballot.getState() == CoordinatorBallot.WAITING_LAST_VOTE) {
                ballot.registerLastVote(sender, message.getVote());
                int majority = ballotNumber.isFast() ? fastMajority : classicMajority;
                if (ballot.receivedLastVote() >= majority) {
                    PaxosMessage reply = new PaxosMessage(
                            PaxosMessage.BEGIN_BALLOT, decreeNumber, 
                            ballotNumber, null, ballot.getWinningProposal());
                    transport.sendMessage(reply);
                    ballot.setState(CoordinatorBallot.PENDING_SUCCESS);
                }
            }
        }
    }

    /**
     * Processes a <code>PaxosMessage.LAST_VOTE_INACTIVE</code> message
     * received by the coordinator. Messages referring to the wrong ballot
     * number are ignored. <p>
     * 
     * @param message the message received.
     * @param sender the message sender.
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    private void processLastVoteInactive(PaxosMessage message, ProcessId sender)
            throws TreplicaIOException, TreplicaSerializationException {
        BallotNumber ballotNumber = ledger.getInactiveLastTried();
        if (ballotNumber.equals(message.getBallotNumber())) {
            activationAnswers.put(sender, message);
            activationTimestamp = System.currentTimeMillis();
        }
        int majority = ballotNumber.isFast() ? fastMajority : classicMajority;
        if (activationAnswers.size() >= majority) {
            processMessages();
            state = ACTIVE;
        }
    }

    /**
     * Processes all messages received during activation. This method
     * should be called after a majority is reached. It will update
     * the ledger with all SUCCESS messages received and will create
     * and update ballots with the LAST_VOTE and LARGER_BALLOT messages
     * received. <p>
     * 
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    private void processMessages()
            throws TreplicaIOException, TreplicaSerializationException {
        for (Iterator i = activationAnswers.entrySet().iterator(); i.hasNext(); ) {
            Map.Entry entry = (Entry) i.next();
            ProcessId sender = (ProcessId) entry.getKey();
            List messages = (List) ((PaxosMessage) entry.getValue()).
                getExtraData().get(PaxosMessage.EXTRA_MESSAGES);
            for (Iterator j = messages.iterator(); j.hasNext(); ) {
                PaxosMessage message = (PaxosMessage) j.next();
                long decreeNumber = message.getDecreeNumber();
                if (message.getType() == PaxosMessage.SUCCESS) {
                    if (!ledger.isDecided(decreeNumber)) {
                        ledger.write(decreeNumber, message.getProposal());
                    }
                    ballots.remove(new Long(decreeNumber));
                } else if (message.getType() == PaxosMessage.LAST_VOTE) {
                    createBallotIfNecessary(decreeNumber);
                    processLastVote(message, sender);
                } else if (message.getType() == PaxosMessage.LARGER_BALLOT) {
                    ledger.getLastTried(decreeNumber); /* activates decree */
                    ledger.ensureHigherBallotNumber(message.getBallotNumber());
                }
            }
        }
        for (long i = ledger.firstUndecidedDecree();
             i <= ledger.lastActiveDecree(); i++) {
            if (!ledger.isDecided(i)) {
                createBallotIfNecessary(i);
            }
        }
        BallotNumber ballotNumber = ledger.getInactiveLastTried();
        if (ballotNumber.isFast()) {
            PaxosMessage message =
                new PaxosMessage(PaxosMessage.ANY, ledger.lastActiveDecree() + 1,
                        ledger.getInactiveLastTried(), null, null);
            transport.sendMessage(message);
        }
    }

    /**
     * Creates and registers a new ballot if one isn't already registered.
     * The new ballot is started in the WAITING_LAST_VOTE state but no
     * BEGIN_BALLOT messages are sent by this method. <p>
     * 
     * @param decreeNumber the decree number of the ballot.
     */
    private void createBallotIfNecessary(long decreeNumber) {
        CoordinatorBallot ballot = 
            (CoordinatorBallot) ballots.get(new Long(decreeNumber));
        if (ballot == null) {
            ballot = new CoordinatorBallot(CoordinatorBallot.WAITING_LAST_VOTE);
            ballots.put(new Long(decreeNumber), ballot);
        }
    }

    /**
     * Processes a <code>PaxosMessage.LARGER_BALLOT</code> message received
     * by the coordinator. The fact this message is received indicates another
     * coordinator is or was present with a possibly larger inactive last
     * vote. If this coordinator still believes it is active, it must
     * re-execute activation to get accurate last vote inactive promises. <p>
     * 
     * @param message the message received.
     * @param sender the message sender.
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    private void processLargerBallot(PaxosMessage message)
            throws TreplicaIOException, TreplicaSerializationException {
        if (ledger.getInactiveLastTried().compareTo(message.getBallotNumber()) < 0) {
            ledger.ensureHigherBallotNumber(message.getBallotNumber());
            deactivate();
            activate();
        }
    }
    
    /**
     * Process a clock tick generated by the protocol. Depending on the
     * current state of this coordinator, it activates one of the two recurring
     * activities: <code>startActivation</code> or <code>restartBallots</code>.
     * <p>
     * 
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    public void processTick() throws TreplicaIOException, TreplicaSerializationException {
        if (state == ACTIVATING) {
            startActivation();
        } else if (state == ACTIVE) {
            restartBallots();
        }
    }

    /**
     * Starts (or restarts) the activation process. <p>
     * 
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    private void startActivation()
            throws TreplicaIOException, TreplicaSerializationException {
        if ((System.currentTimeMillis() - activationTimestamp) > roundtrip) {
            ballots = new HashMap();
            activationAnswers = new HashMap();
            BallotNumber ballot = useFast ?
                                  ledger.generateNextFastBallotNumber() : 
                                  ledger.generateNextClassicBallotNumber();
            for (long i = ledger.firstUndecidedDecree();
                 i <= ledger.lastActiveDecree(); i++) {
                if (ledger.isActive(i)) {
                    ledger.setLastTried(i, ballot);
                }
            }
            ledger.setInactiveLastTried(ballot);
            PaxosMessage message =
                new PaxosMessage(PaxosMessage.NEXT_BALLOT_INACTIVE,
                        ledger.firstUndecidedDecree(), 
                        ledger.getInactiveLastTried(), null, null);
            transport.sendMessage(message);
            activationTimestamp = System.currentTimeMillis();
        }
    }

    /**
     * Restart all stale ballots. A stale ballot is one that have not received
     * a message for roundtrip milliseconds. <p> 
     * 
     * @throws TreplicaSerializationException if a serialization error occurs.
     * @throws TreplicaIOException if an I/O error occurs.
     */
    private void restartBallots() 
            throws TreplicaIOException, TreplicaSerializationException {
        long now = System.currentTimeMillis();
        for (Iterator i = ballots.entrySet().iterator(); i.hasNext(); ) {
            Map.Entry entry = (Entry) i.next();
            long decreeNumber = ((Long) entry.getKey()).longValue();
            CoordinatorBallot ballot = (CoordinatorBallot) entry.getValue();
            if (ledger.isDecided(decreeNumber)) {
                i.remove();
            } else if ((now - ballot.getTimestamp()) > roundtrip) {
                startCompleteBallot(decreeNumber, ballot.getWinningProposal());
            }
        }
    }

}
