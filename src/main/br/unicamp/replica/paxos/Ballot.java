/*
 * Replica - A Replicated Objects Testbed
 *
 * Copyright © 2007 Gustavo Maciel Dias Vieira
 *
 * This file is part of Replica.
 *
 * Replica is free software; you can redistribute it and/or modify it
 * under the terms of the GNU General Public License as published by the
 * Free Software Foundation; either version 2 of the License, or (at
 * your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * General Public License for more details.
 *
 * You should have received a copy of the GNU General Public
 * License along with this program; if not, write to the
 * Free Software Foundation, Inc., 59 Temple Place - Suite 330,
 * Boston, MA 02111-1307, USA.
 */

package br.unicamp.replica.paxos;

import java.util.HashSet;

import br.unicamp.replica.ProcessId;

/**
 * This class holds the volatile data about a ballot. A winning vote of
 * <code>null</code> indicates a no-op decree. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class Ballot {
    
    public final static int WAITING_PREV_VOTE = 0;
    public final static int WAITING_VOTED = 1;
    
    private int state;
    private long timestamp;
    private HashSet lastVoteQuorum;
    private BallotNumber latestBallot;
    private Vote winningVote;
    private HashSet votedQuorum;
   
    /**
     * Creates the volatile data about a ballot in a provided state and
     * sets the winning vote. Possible states are
     * <code>Ballot.WAITING_PREV_VOTE</code> and
     * <code>Ballot.WAITING_VOTED</code>. <p>
     * 
     * @param state the state.
     * @param winningVote the winning vote.
     */
    public Ballot(int state, Vote winningVote) {
        this.state = state;
        lastVoteQuorum = new HashSet();
        latestBallot = null;
        this.winningVote = winningVote;
        votedQuorum = new HashSet();
        setTimestamp();
    }

    /**
     * Creates the volatile data about a ballot in a provided state.
     * Possible states are <code>Ballot.WAITING_PREV_VOTE</code> and
     * <code>Ballot.WAITING_VOTED</code>. <p>
     * 
     * @param state the state.
     * @param winningVote the winning vote.
     */
    public Ballot(int state) {
        this(state, null);
    }

    /**
     * Sets the timestamp to the current time. <p>
     */
    private void setTimestamp() {
        timestamp = System.currentTimeMillis();
    }

    /**
     * Returns the timestamp of the last message related change to this
     * ballot. <p>
     * 
     * @return the timestamp of the last message related change to this
     *         ballot.
     */
    public long getTimestamp() {
        return timestamp;
    }

    /**
     * Returns the state of this ballot. Possible values are
     * <code>Ballot.WAITING_PREV_VOTE</code> and
     * <code>Ballot.WAITING_VOTED</code>. <p>
     * 
     * @return the state of this ballot.
     */
    public int getState() {
        return state;
    }

    /**
     * Records the state of this ballot. Possible values are
     * <code>Ballot.WAITING_PREV_VOTE</code> and
     * <code>Ballot.WAITING_VOTED</code>. <p>
     * 
     * @param state the state of this ballot.
     */
    public void setState(int state) {
        this.state = state;
    }

    /**
     * Registers a last vote message. If the process has already sent a last
     * vote message for this ballot, this method does nothing. <p>
     * 
     * FIXME: Count never voted (null) correctly. And test it.
     * 
     * @param ballot the ballot the last vote was cast.
     * @param process the process who cast the last vote.
     * @param vote the last vote.
     */
    public void registerLastVote(BallotNumber ballot, ProcessId process, Vote vote) {
        if (lastVoteQuorum.add(process)) {
            if (latestBallot == null || latestBallot.compareTo(ballot) < 0) {
                latestBallot = ballot;
                winningVote = vote;
            }
            setTimestamp();
        } 
    }

    /**
     * Returns the number of last votes registered for this ballot. <p>
     * 
     * @return the number of last votes registered for this ballot.
     */
    public int receivedLastVote() {
        return lastVoteQuorum.size();
    }
    
    /**
     * Returns the winning vote among all last votes received. The winning vote
     * is the one with the largest ballot number. <p>
     * 
     * @return the winning vote among all last votes received.
     */
    public Vote getWinningVote() {
        return winningVote;
    }
    
    /**
     * Forcibly sets the winning vote regardless of the last votes received. <p>
     * 
     * @param winningVote the new winning vote.
     */
    public void setWinningVote(Vote winningVote) {
        this.winningVote = winningVote;
    }

    /**
     * Registers a voted message. If the process has already sent a
     * voted message for this ballot, this method does nothing. <p>
     * 
     * @param process the process who voted.
     */
    public void registerVoted(ProcessId process) {
        if (votedQuorum.add(process)) {
            setTimestamp();
        } 
    }
    
    /**
     * Returns the number of voted messages registered for this ballot. <p>
     * 
     * @return the number of voted messages registered for this ballot.
     */
    public int receivedVoted() {
        return votedQuorum.size();
    }
    
}
