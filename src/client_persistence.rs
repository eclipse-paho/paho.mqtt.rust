// client_persistence.rs
//
// This file is part of the Eclipse Paho MQTT Rust Client library.
//

/*******************************************************************************
 * Copyright (c) 2017-2026 Frank Pagliughi <fpagliughi@mindspring.com>
 *
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Eclipse Public License v2.0
 * and Eclipse Distribution License v1.0 which accompany this distribution.
 *
 * The Eclipse Public License is available at
 *    http://www.eclipse.org/legal/epl-v20.html
 * and the Eclipse Distribution License is available at
 *   http://www.eclipse.org/org/documents/edl-v10.php.
 *
 * Contributors:
 *    Frank Pagliughi - initial implementation and documentation
 *******************************************************************************/

use std::{
    ffi::{CStr, CString},
    mem,
    os::raw::{c_char, c_int, c_void},
    ptr, slice,
};

use crate::{errors::Result, ffi, to_c_bool};

// TODO: Should we have a specific PersistenceResult/Error?

/// Return value for a successful persistence operation
pub const PERSISTENCE_SUCCESS: c_int = ffi::MQTTASYNC_SUCCESS as c_int;

/// Return value for a failed persistence operation
pub const PERSISTENCE_ERROR: c_int = ffi::MQTTCLIENT_PERSISTENCE_ERROR;

/// Trait to implement custom persistence in the client.
pub trait ClientPersistence {
    /// Open and initialize the persistent store.
    /// * `client_id` The unique client identifier.
    /// * `server_uri` The address of the server to which the client is
    ///   connected.
    fn open(&mut self, client_id: &str, server_uri: &str) -> Result<()>;

    /// Close the persistence store.
    fn close(&mut self) -> Result<()>;

    /// Put data into the persistence store.
    /// * `key` The key to the data.
    /// * `buffers` The data to place into the store. Note that these can be
    ///   concatenated into a single, contiguous unit if helpful.
    fn put(&mut self, key: &str, buffers: Vec<&[u8]>) -> Result<()>;

    /// Gets data from the persistence store.
    /// * `key` They key for the desired data.
    fn get(&mut self, key: &str) -> Result<Vec<u8>>;

    /// Removes data for the specified key.
    /// * `key` The key for the data to remove.
    ///
    /// The C library asks to remove keys that might not exist, such as
    /// every key it could have used for an acknowledged message. Removing
    /// a missing key can return `Ok` or an error. On an error, the library
    /// checks [`contains_key()`](Self::contains_key), and only reports a
    /// failure if the key is still there.
    fn remove(&mut self, key: &str) -> Result<()>;

    /// Gets the keys that are currently in the persistence store
    fn keys(&mut self) -> Result<Vec<String>>;

    /// Clear the persistence store so that it no longer contains any data.
    fn clear(&mut self) -> Result<()>;

    /// Determines if the persistence store contains the key.
    /// * `key` The key to look for.
    fn contains_key(&mut self, key: &str) -> bool;
}

/// The type for a client persistence object.
pub type ClientPersistenceType = Box<Box<dyn ClientPersistence + Send>>;

/////////////////////////////////////////////////////////////////////////////

/// A struct to wrap the user-defined client persistence objects for the
/// C library, including the callback funtions from the C library.
/// These functions receive the persistence callbacks from the C library and
/// then pass them on to the user-supplied struct which implements the
/// ClientPersistence trait.
///
/// Note that the C library _does not_ keep a copy of the
/// MQTTClient_persistence object, so the client must keep one and keep it
/// at a consistent address. Thus it should be kept in a box on the heap.
pub struct UserPersistence {
    /// The underlying struct for the C library
    pub(crate) copts: ffi::MQTTClient_persistence,
    /// The user-supplied persistence object
    _persistence: ClientPersistenceType,
}

impl UserPersistence {
    /// Creates a new user persistence object.
    pub fn new(mut persistence: ClientPersistenceType) -> UserPersistence {
        let context = &mut *persistence as *mut Box<dyn ClientPersistence + Send> as _;

        UserPersistence {
            copts: ffi::MQTTClient_persistence {
                context,
                popen: Some(UserPersistence::on_open),
                pclose: Some(UserPersistence::on_close),
                pput: Some(UserPersistence::on_put),
                pget: Some(UserPersistence::on_get),
                premove: Some(UserPersistence::on_remove),
                pkeys: Some(UserPersistence::on_keys),
                pclear: Some(UserPersistence::on_clear),
                pcontainskey: Some(UserPersistence::on_contains_key),
            },
            _persistence: persistence,
        }
    }

    /// Callback from the C library to open the persistence store.
    /// On entry, the 'context' has the address of the user's persistence
    /// object which is reassigned to the 'handle'.
    /// Subsequent calls have the object address as the handle.
    ///
    /// # Safety
    ///
    /// This is a callback directly from the C library. All parameters
    /// parameters must be checked for validity (NULL pointers, etc)
    ///
    pub unsafe extern "C" fn on_open(
        handle: *mut *mut c_void,
        client_id: *const c_char,
        server_uri: *const c_char,
        context: *mut c_void,
    ) -> c_int {
        trace!("UserPersistence::on_open");
        if !handle.is_null() && !client_id.is_null() && !server_uri.is_null() && !context.is_null()
        {
            let client_id = CStr::from_ptr(client_id).to_str().unwrap();
            let server_uri = CStr::from_ptr(server_uri).to_str().unwrap();

            let persist = &mut *(context as *mut Box<dyn ClientPersistence>);

            if persist.open(client_id, server_uri).is_ok() {
                *handle = context;
                return PERSISTENCE_SUCCESS;
            }
        }
        PERSISTENCE_ERROR
    }

    /// Callback from the C library to close the persistence store.
    ///
    /// # Safety
    ///
    /// This is a callback directly from the C library. All parameters
    /// parameters must be checked for validity (NULL pointers, etc)
    ///
    pub unsafe extern "C" fn on_close(handle: *mut c_void) -> c_int {
        trace!("UserPersistence::on_close");
        if handle.is_null() {
            return PERSISTENCE_ERROR;
        }

        let persist = &mut *(handle as *mut Box<dyn ClientPersistence>);

        match persist.close() {
            Ok(_) => PERSISTENCE_SUCCESS,
            Err(_) => PERSISTENCE_ERROR,
        }
    }

    /// Callback from the C library to add data to the persistence store.
    ///
    /// # Safety
    ///
    /// This is a callback directly from the C library. All parameters
    /// parameters must be checked for validity (NULL pointers, etc)
    ///
    pub unsafe extern "C" fn on_put(
        handle: *mut c_void,
        key: *mut c_char,
        bufcount: c_int,
        buffers: *mut *mut c_char,
        buflens: *mut c_int,
    ) -> c_int {
        trace!("UserPersistence::on_put");
        if handle.is_null() || key.is_null() || buffers.is_null() || buflens.is_null() {
            return PERSISTENCE_ERROR;
        }
        if bufcount == 0 {
            return PERSISTENCE_SUCCESS;
        }
        let persist = &mut *(handle as *mut Box<dyn ClientPersistence>);
        let key = CStr::from_ptr(key).to_str().unwrap();

        let mut bufs: Vec<&[u8]> = Vec::new();

        for i in 0..bufcount as isize {
            let buf = slice::from_raw_parts_mut(
                *buffers.offset(i) as *mut u8,
                *buflens.offset(i) as usize,
            );
            bufs.push(buf);
        }
        match persist.put(key, bufs) {
            Ok(_) => PERSISTENCE_SUCCESS,
            Err(_) => PERSISTENCE_ERROR,
        }
    }

    /// Callback from the C library to retrieve data from the
    /// persistence store.
    ///
    /// # Safety
    ///
    /// This is a callback directly from the C library. All parameters
    /// parameters must be checked for validity (NULL pointers, etc)
    ///
    pub unsafe extern "C" fn on_get(
        handle: *mut c_void,
        key: *mut c_char,
        buffer: *mut *mut c_char,
        buflen: *mut c_int,
    ) -> c_int {
        trace!("UserPersistence::on_get");
        if handle.is_null() || key.is_null() || buffer.is_null() || buflen.is_null() {
            return PERSISTENCE_ERROR;
        }
        let persist = &mut *(handle as *mut Box<dyn ClientPersistence>);
        let key = CStr::from_ptr(key).to_str().unwrap();

        match persist.get(key) {
            Ok(buf) => {
                // buf: Vec<u8>
                let n = buf.len();
                let cbuf = libc::malloc(n) as *mut u8;
                ptr::copy(buf.as_ptr(), cbuf, n);
                *buffer = cbuf as *mut c_char;
                *buflen = n as c_int;
                PERSISTENCE_SUCCESS
            }
            Err(_) => PERSISTENCE_ERROR,
        }
    }

    /// Callback from the C library to delete specific data from the
    /// persistence store.
    ///
    /// # Safety
    ///
    /// This is a callback directly from the C library. All parameters
    /// parameters must be checked for validity (NULL pointers, etc)
    ///
    pub unsafe extern "C" fn on_remove(handle: *mut c_void, key: *mut c_char) -> c_int {
        trace!("UserPersistence::on_remove");
        if handle.is_null() || key.is_null() {
            return PERSISTENCE_ERROR;
        }
        let persist = &mut *(handle as *mut Box<dyn ClientPersistence>);
        let key = CStr::from_ptr(key).to_str().unwrap();

        // The C library removes keys that might not exist, and doesn't
        // complete a QoS 1 or 2 publish if any removal fails. So removing
        // a missing key is a success, even if the store returns an error.
        match persist.remove(key) {
            Ok(_) => PERSISTENCE_SUCCESS,
            Err(_) if !persist.contains_key(key) => PERSISTENCE_SUCCESS,
            Err(_) => PERSISTENCE_ERROR,
        }
    }

    /// Callback from the C library to retrieve the set of keys from the
    /// persistence store.
    ///
    /// # Safety
    ///
    /// This is a callback directly from the C library. All parameters
    /// parameters must be checked for validity (NULL pointers, etc)
    ///
    pub unsafe extern "C" fn on_keys(
        handle: *mut c_void,
        keys: *mut *mut *mut c_char,
        nkeys: *mut c_int,
    ) -> c_int {
        trace!("UserPersistence::on_keys");
        if handle.is_null() || keys.is_null() || nkeys.is_null() {
            return PERSISTENCE_ERROR;
        }

        let persist = &mut *(handle as *mut Box<dyn ClientPersistence>);

        *keys = ptr::null_mut();
        *nkeys = 0;

        match persist.keys() {
            Ok(k) => {
                // k: Vec<String>
                let n = k.len();
                if n != 0 {
                    // TODO OPTIMIZE: This does a lot of copying
                    let ckeys = libc::malloc(n * mem::size_of::<usize>()) as *mut *mut c_char;
                    for (i, s) in k.into_iter().enumerate() {
                        let s = CString::new(s).unwrap();
                        let sb = s.as_bytes_with_nul();
                        let sn = sb.len();
                        let cbuf = libc::malloc(sn) as *mut c_char;
                        ptr::copy(sb.as_ptr(), cbuf as *mut u8, sn);

                        *ckeys.add(i) = cbuf;
                    }
                    *keys = ckeys;
                    *nkeys = n as c_int;
                }
                PERSISTENCE_SUCCESS
            }
            Err(_) => PERSISTENCE_ERROR,
        }
    }

    /// Callback from the C library to remove all the data from the
    /// persistence store.
    ///
    /// # Safety
    ///
    /// This is a callback directly from the C library. All parameters
    /// parameters must be checked for validity (NULL pointers, etc)
    ///
    pub unsafe extern "C" fn on_clear(handle: *mut c_void) -> c_int {
        trace!("UserPersistence::on_clear");
        if handle.is_null() {
            return PERSISTENCE_ERROR;
        }
        let persist = &mut *(handle as *mut Box<dyn ClientPersistence>);

        match persist.clear() {
            Ok(_) => PERSISTENCE_SUCCESS,
            Err(_) => PERSISTENCE_ERROR,
        }
    }

    /// Callback from the C library to determine if the store contains
    /// the specified key.
    ///
    /// # Safety
    ///
    /// This is a callback directly from the C library. All parameters
    /// must be checked for validity (NULL pointers, etc)
    ///
    pub unsafe extern "C" fn on_contains_key(handle: *mut c_void, key: *mut c_char) -> c_int {
        trace!("UserPersistence::on_contains_key");
        if handle.is_null() || key.is_null() {
            return PERSISTENCE_ERROR;
        }
        let persist = &mut *(handle as *mut Box<dyn ClientPersistence>);
        let key = CStr::from_ptr(key).to_str().unwrap();

        to_c_bool(persist.contains_key(key))
    }
}

/////////////////////////////////////////////////////////////////////////////
//                              Unit Tests
/////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Error;
    use std::{collections::HashMap, ffi::CString};

    // A store that returns an error when removing a missing key, like the
    // one in the `async_persist_publish` example. If `stuck` is set, it
    // can't remove anything.
    #[derive(Default)]
    struct TestPersistence {
        map: HashMap<String, Vec<u8>>,
        stuck: bool,
    }

    impl ClientPersistence for TestPersistence {
        fn open(&mut self, _client_id: &str, _server_uri: &str) -> Result<()> {
            Ok(())
        }

        fn close(&mut self) -> Result<()> {
            Ok(())
        }

        fn put(&mut self, key: &str, buffers: Vec<&[u8]>) -> Result<()> {
            self.map.insert(key.to_string(), buffers.concat());
            Ok(())
        }

        fn get(&mut self, key: &str) -> Result<Vec<u8>> {
            self.map.get(key).cloned().ok_or(Error::PersistenceError)
        }

        fn remove(&mut self, key: &str) -> Result<()> {
            if self.stuck {
                return Err(Error::PersistenceError);
            }
            self.map
                .remove(key)
                .map(|_| ())
                .ok_or(Error::PersistenceError)
        }

        fn keys(&mut self) -> Result<Vec<String>> {
            Ok(self.map.keys().cloned().collect())
        }

        fn clear(&mut self) -> Result<()> {
            self.map.clear();
            Ok(())
        }

        fn contains_key(&mut self, key: &str) -> bool {
            self.map.contains_key(key)
        }
    }

    // Calls on_remove() the way the C library does, with a pointer to the
    // boxed store as the handle.
    fn remove(persist: &mut Box<dyn ClientPersistence>, key: &str) -> c_int {
        let key = CString::new(key).unwrap();
        unsafe {
            UserPersistence::on_remove(
                persist as *mut Box<dyn ClientPersistence> as *mut c_void,
                key.as_ptr() as *mut c_char,
            )
        }
    }

    #[test]
    fn test_remove() {
        let mut persist: Box<dyn ClientPersistence> = Box::new(TestPersistence::default());
        persist.put("s-1", vec![b"abc"]).unwrap();

        assert_eq!(remove(&mut persist, "s-1"), PERSISTENCE_SUCCESS);
        assert!(!persist.contains_key("s-1"));
    }

    // The C library removes keys that were never stored.
    #[test]
    fn test_remove_missing_key() {
        let mut persist: Box<dyn ClientPersistence> = Box::new(TestPersistence::default());
        assert_eq!(remove(&mut persist, "sc-1"), PERSISTENCE_SUCCESS);
    }

    #[test]
    fn test_remove_failure() {
        let mut persist: Box<dyn ClientPersistence> = Box::new(TestPersistence {
            stuck: true,
            ..TestPersistence::default()
        });
        persist.put("s-1", vec![b"abc"]).unwrap();

        assert_eq!(remove(&mut persist, "s-1"), PERSISTENCE_ERROR);
        assert!(persist.contains_key("s-1"));

        // A missing key is still a success.
        assert_eq!(remove(&mut persist, "sc-1"), PERSISTENCE_SUCCESS);
    }
}
