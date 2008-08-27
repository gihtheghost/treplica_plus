/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2008 Luiz Eduardo Buzato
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

package br.unicamp.treplica;

import br.unicamp.treplica.TreplicaException;

/**
 * @author Luiz Eduardo Buzato
 */
public class NoSuchElementException extends TreplicaException {
	
	private static final long serialVersionUID = -3203204009196182422L;

	public NoSuchElementException() {
		super();
	}
	
	public NoSuchElementException(String message) {
		super(message);
	}
	
	public NoSuchElementException(String message, Throwable cause) {
		super(message, cause);
	}
	
	public NoSuchElementException(Throwable cause) {
		super(cause);
	}

}
