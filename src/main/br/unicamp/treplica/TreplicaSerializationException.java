/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2007 Gustavo Maciel Dias Vieira
 *
 * This file is part of Treplica.
 *
 * Treplica is free software; you can redistribute it and/or modify it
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

package br.unicamp.treplica;

/**
 * This class implements a Treplica serialization exception. This exception is
 * thrown when a failure occurs when converting an object to and from its
 * serializable form. <p>
 * 
 * @author Gustavo Maciel Dias Vieira
 */
public class TreplicaSerializationException extends TreplicaException {
    private static final long serialVersionUID = -1242108592975787362L;

    /**
     * Constructs a new <code>TreplicaSerializationException</code> object with
     * <code>null</code> as its detail message. <p>
     */
    public TreplicaSerializationException() {
        super();
    }

    /**
     * Constructs a new <code>TreplicaSerializationException</code> object with
     * the specified detail message. <p>
     *
     * @param message the detail message.
     */
    public TreplicaSerializationException(String message) {
        super(message);
    }

    /**
     * Constructs a new <code>TreplicaSerializationException</code> object with
     * the specified detail message and cause. <p>
     *
     * @param message the detail message.
     * @param cause the cause.
     */
    public TreplicaSerializationException(String message, Throwable cause) {
        super(message, cause);
    }

    /**
     * Constructs a new <code>TreplicaSerializationException</code> object with
     * the specified cause and a detail message of
     * <code>cause.toString()</code>. <p>
     *
     * @param cause the cause.
     */
    public TreplicaSerializationException(Throwable cause) {
        super(cause);
    }
}
