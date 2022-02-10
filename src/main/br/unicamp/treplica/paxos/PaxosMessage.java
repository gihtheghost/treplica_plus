/*
 * Treplica - Paxos-based Replication Middleware
 *
 * Copyright © 2010-2022 Gustavo Maciel Dias Vieira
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

import java.io.Serializable;

import br.unicamp.treplica.paxos.ledger.Ledger;

/**
 * This class implements all messages sent by the Paxos protocol. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class PaxosMessage implements Serializable {
    private static final long serialVersionUID = -7879617906791748788L;
    
    public static final int LEADER               = 0;
    public static final int PASS                 = 1;
    public static final int NEXT_BALLOT          = 2;
    public static final int NEXT_BALLOT_INACTIVE = 3;
    public static final int LAST_VOTE            = 4;
    public static final int LAST_VOTE_INACTIVE   = 5;
    public static final int BEGIN_BALLOT         = 6;
    public static final int VOTED                = 7;
    public static final int SUCCESS              = 8;
    public static final int LARGER_BALLOT        = 9;
    public static final int ANY                  = 10;

    private int sender;
    private int type;
    private long decreeNumber;
    private BallotNumber ballotNumber;
    private Vote vote;
    private Proposal proposal;
   
    /**
     * Creates a Paxos message. <p>
     * 
     * @param sender the Paxos id of this message sender.
     * @param type the type of this message.
     * @param decreeNumber the decree number this message refers to.
     * @param ballotNumber the ballot number, if applicable.
     * @param vote the vote, if applicable.
     * @param proposal the proposal, if applicable.
     */
    public PaxosMessage(int sender, int type, long decreeNumber, 
            BallotNumber ballotNumber, Vote vote, Proposal proposal) {
        this.sender = sender;
        this.type = type;
        this.decreeNumber = decreeNumber;
        this.ballotNumber = ballotNumber;
        this.vote = vote;
        this.proposal = proposal;
    }

    /**
     * Returns the Paxos id of this message sender. <p>
     * 
     * @return the Paxos id of this message sender.
     */
    public int getSender() {
        return sender;
    }

    /**
     * Returns the type of this message. <p>
     * 
     * @return the type of this message.
     */
    public int getType() {
        return type;
    }

    /**
     * Returns the decree number this message refers to. <p>
     * 
     * @return the decree number this message refers to.
     */
    public long getDecreeNumber() {
        return decreeNumber;
    }

    /**
     * Returns the ballot number, if applicable. <p>
     * 
     * @return the ballot number; <code>null</code> if this type of message
     *         doesn't hold a ballot number.
     */
    public BallotNumber getBallotNumber() {
        return ballotNumber;
    }

    /**
     * Returns the vote, if applicable. <p>
     * 
     * @return the vote; <code>null</code> if this type of message
     *         doesn't hold a vote.
     */
    public Vote getVote() {
        return vote;
    }

    /**
     * Returns the proposal, if applicable. <p>
     *
     * @return the proposal; <code>null</code> if this type of message
     *         doesn't hold a proposal.
     */
    public Proposal getProposal() {
        return proposal;
    }

    @Override
    public String toString() {
        return Integer.toHexString(sender) + ":" + type + ":" + decreeNumber
                + ":" + ballotNumber + ":" + vote + ":" + proposal;
    }

    /**
     * Creates a Paxos message of type LEADER. <p>
     *
     * @param sender the Paxos id of this message sender.
     * @param counter the counter of this leader message.
     * @return a new Paxos message with the provided parameters.
     */
    public static PaxosMessage createLeader(int sender, long counter) {
        return new PaxosMessage(sender, LEADER, counter, null, null, null);
    }

    /**
     * Creates a Paxos message of type PASS. <p>
     *
     * @param sender the Paxos id of this message sender.
     * @param decreeNumber the decree number this message refers to.
     * @param proposal the proposal.
     * @return a new Paxos message with the provided parameters.
     */
    public static PaxosMessage createPass(int sender, long decreeNumber,
            Proposal proposal) {
        return new PaxosMessage(sender, PASS, decreeNumber, null, null, proposal);
    }

    /**
     * Creates a Paxos message of type NEXT_BALLOT. <p>
     *
     * @param sender the Paxos id of this message sender.
     * @param decreeNumber the decree number this message refers to.
     * @param ballotNumber the ballot number.
     * @return a new Paxos message with the provided parameters.
     */
    public static PaxosMessage createNextBallot(int sender, long decreeNumber,
            BallotNumber ballotNumber) {
        return new PaxosMessage(sender, NEXT_BALLOT, decreeNumber, ballotNumber,
               null, null);
    }

    /**
     * Creates a Paxos message of type NEXT_BALLOT_INACTIVE. <p>
     *
     * @param sender the Paxos id of this message sender.
     * @param ballotNumber the ballot number.
     * @return a new Paxos message with the provided parameters.
     */
    public static PaxosMessage createNextBallotInactive(int sender,
            BallotNumber ballotNumber) {
        return new PaxosMessage(sender, NEXT_BALLOT_INACTIVE, Ledger.NULL_COUNTER,
                ballotNumber, null, null);
    }

    /**
     * Creates a Paxos message of type LAST_VOTE. <p>
     *
     * @param sender the Paxos id of this message sender.
     * @param decreeNumber the decree number this message refers to.
     * @param ballotNumber the ballot number.
     * @param vote the vote.
     * @return a new Paxos message with the provided parameters.
     */
    public static PaxosMessage createLastVote(int sender, long decreeNumber,
            BallotNumber ballotNumber, Vote vote) {
        return new PaxosMessage(sender, LAST_VOTE, decreeNumber, ballotNumber,
                vote, null);
    }

    /**
     * Creates a Paxos message of type LAST_VOTE_INACTIVE. <p>
     *
     * @param sender the Paxos id of this message sender.
     * @param decreeNumber the decree number this message refers to.
     * @param ballotNumber the ballot number.
     * @return a new Paxos message with the provided parameters.
     */
    public static PaxosMessage createLastVoteInactive(int sender,
            long decreeNumber, BallotNumber ballotNumber) {
        return new PaxosMessage(sender, LAST_VOTE_INACTIVE, decreeNumber,
                ballotNumber, null, null);
    }

    /**
     * Creates a Paxos message of type BEGIN_BALLOT. <p>
     *
     * @param sender the Paxos id of this message sender.
     * @param decreeNumber the decree number this message refers to.
     * @param ballotNumber the ballot number.
     * @param proposal the proposal.
     * @return a new Paxos message with the provided parameters.
     */
    public static PaxosMessage createBeginBallot(int sender, long decreeNumber,
            BallotNumber ballotNumber, Proposal proposal) {
        return new PaxosMessage(sender, BEGIN_BALLOT, decreeNumber,
                ballotNumber, null, proposal);
    }

    /**
     * Creates a Paxos message of type VOTED. <p>
     *
     * @param sender the Paxos id of this message sender.
     * @param decreeNumber the decree number this message refers to.
     * @param ballotNumber the ballot number.
     * @param proposal the proposal.
     * @return a new Paxos message with the provided parameters.
     */
    public static PaxosMessage createVoted(int sender, long decreeNumber,
            BallotNumber ballotNumber, Proposal proposal) {
        return new PaxosMessage(sender, VOTED, decreeNumber, ballotNumber,
                null, proposal);
    }

    /**
     * Creates a Paxos message of type SUCCESS. <p>
     *
     * @param sender the Paxos id of this message sender.
     * @param decreeNumber the decree number this message refers to.
     * @param proposal the proposal.
     * @return a new Paxos message with the provided parameters.
     */
    public static PaxosMessage createSuccess(int sender, long decreeNumber,
            Proposal proposal) {
        return new PaxosMessage(sender, SUCCESS, decreeNumber, null, null,
                proposal);
    }

    /**
     * Creates a Paxos message of type LARGER_BALLOT. <p>
     *
     * @param sender the Paxos id of this message sender.
     * @param ballotNumber the ballot number.
     * @return a new Paxos message with the provided parameters.
     */
    public static PaxosMessage createLargerBallot(int sender,
            BallotNumber ballotNumber) {
        return new PaxosMessage(sender, LARGER_BALLOT, Ledger.NULL_COUNTER,
               ballotNumber, null, null);
    }

    /**
     * Creates a Paxos message of type ANY. <p>
     *
     * @param sender the Paxos id of this message sender.
     * @param decreeNumber the decree number this message refers to.
     * @param ballotNumber the ballot number.
     * @return a new Paxos message with the provided parameters.
     */
    public static PaxosMessage createAny(int sender, long decreeNumber,
            BallotNumber ballotNumber) {
        return new PaxosMessage(sender, ANY, decreeNumber, ballotNumber,
               null, null);
    }

}
