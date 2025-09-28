import * as Location from 'expo-location';
import * as TaskManager from 'expo-task-manager';
import * as BackgroundFetch from 'expo-background-fetch';
import AsyncStorage from '@react-native-async-storage/async-storage';
import { Platform } from 'react-native';

const BACKGROUND_LOCATION_TASK = 'background-location-task';
const BACKGROUND_FETCH_TASK = 'background-fetch-task';
const DRIVER_SESSION_KEY = 'driver_session';

// Background location task for native platforms
TaskManager.defineTask(BACKGROUND_LOCATION_TASK, async ({ data, error }) => {
  if (error) {
    console.error('Background location task error:', error);
    return;
  }

  if (data) {
    const { locations } = data as any;
    console.log('📍 Background location update:', locations);
    
    // Check if driver is still online
    const isDriverOnline = await checkDriverOnlineStatus();
    if (!isDriverOnline) {
      console.log('❌ Driver is offline, stopping background location');
      await stopBackgroundLocationTracking();
      return;
    }

    // Send location to database
    if (locations && locations.length > 0) {
      const location = locations[0];
      await sendLocationToDatabase(location);
    }
  }
});

// Background fetch task for periodic location updates
TaskManager.defineTask(BACKGROUND_FETCH_TASK, async () => {
  console.log('📍 Background fetch triggered for location update');
  
  try {
    // Check if driver is online
    const isDriverOnline = await checkDriverOnlineStatus();
    if (!isDriverOnline) {
      console.log('❌ Driver is offline, skipping background location update');
      return BackgroundFetch.BackgroundFetchResult.NoData;
    }

    // Get current location
    const { status } = await Location.getForegroundPermissionsAsync();
    if (status !== 'granted') {
      console.log('❌ Location permission not granted');
      return BackgroundFetch.BackgroundFetchResult.Failed;
    }

    const location = await Location.getCurrentPositionAsync({
      accuracy: Location.Accuracy.BestForNavigation,
      timeout: 15000,
    });

    if (location) {
      await sendLocationToDatabase(location);
      console.log('✅ Background location update successful');
      return BackgroundFetch.BackgroundFetchResult.NewData;
    }

    return BackgroundFetch.BackgroundFetchResult.NoData;
  } catch (error) {
    console.error('❌ Background fetch error:', error);
    return BackgroundFetch.BackgroundFetchResult.Failed;
  }
});

async function checkDriverOnlineStatus(): Promise<boolean> {
  try {
    const storedSession = await AsyncStorage.getItem(DRIVER_SESSION_KEY);
    if (!storedSession) {
      return false;
    }

    const sessionData = JSON.parse(storedSession);
    const driver = sessionData.driver;
    
    // Check if session is not too old (24 hours)
    const sessionAge = Date.now() - sessionData.timestamp;
    if (sessionAge > 24 * 60 * 60 * 1000) {
      return false;
    }

    return driver && driver.status === 'online';
  } catch (error) {
    console.error('Error checking driver status:', error);
    return false;
  }
}

async function sendLocationToDatabase(location: any) {
  try {
    const storedSession = await AsyncStorage.getItem(DRIVER_SESSION_KEY);
    if (!storedSession) {
      console.log('❌ No driver session for background location update');
      return;
    }

    const sessionData = JSON.parse(storedSession);
    const driver = sessionData.driver;

    if (!driver?.user_id) {
      console.log('❌ No driver user_id for background location update');
      return;
    }

    const locationPayload = {
      user_id: driver.user_id,
      latitude: location.coords.latitude,
      longitude: location.coords.longitude,
      heading: location.coords.heading,
      speed: location.coords.speed,
      accuracy: location.coords.accuracy
    };

    console.log('📤 Sending background location to edge function...');
    
    // Get environment variables from stored session or use defaults
    const supabaseUrl = process.env.EXPO_PUBLIC_SUPABASE_URL;
    const supabaseAnonKey = process.env.EXPO_PUBLIC_SUPABASE_ANON_KEY;
    
    const response = await fetch(`${supabaseUrl}/functions/v1/update-driver-location`, {
      method: 'POST',
      headers: {
        'Authorization': `Bearer ${supabaseAnonKey}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify(locationPayload)
    });

    const result = await response.json();
    
    if (result.success) {
      console.log('✅ Background location updated successfully');
    } else {
      console.error('❌ Background location update failed:', result.error);
    }
  } catch (error) {
    console.error('❌ Exception in background location update:', error);
  }
}

export class BackgroundLocationService {
  static async startBackgroundLocationTracking(driverUserId: string): Promise<boolean> {
    try {
      console.log('=== STARTING BACKGROUND LOCATION TRACKING ===');
      console.log('Driver User ID:', driverUserId);
      console.log('Platform:', Platform.OS);

      if (Platform.OS === 'web') {
        console.log('🌐 Web platform: Background location not supported');
        console.log('🌐 Location will only update when app is active');
        return false;
      }

      // Request background location permission
      const { status: backgroundStatus } = await Location.requestBackgroundPermissionsAsync();
      if (backgroundStatus !== 'granted') {
        console.log('❌ Background location permission not granted');
        return false;
      }

      console.log('✅ Background location permission granted');

      // Start background location tracking
      await Location.startLocationUpdatesAsync(BACKGROUND_LOCATION_TASK, {
        accuracy: Location.Accuracy.BestForNavigation,
        timeInterval: 10000, // Every 10 seconds
        distanceInterval: 10, // Every 10 meters
        deferredUpdatesInterval: 10000,
        foregroundService: {
          notificationTitle: 'A1 Taxi - Driver Online',
          notificationBody: 'Sharing location with customers for ride requests',
          notificationColor: '#2563EB',
        },
      });

      // Also register background fetch as fallback
      await BackgroundFetch.registerTaskAsync(BACKGROUND_FETCH_TASK, {
        minimumInterval: 10, // 10 seconds
        stopOnTerminate: false,
        startOnBoot: true,
      });

      console.log('✅ Background location tracking started');
      console.log('✅ Foreground service notification will be shown');
      console.log('✅ Location will update every 10 seconds even when app is closed');
      
      return true;
    } catch (error) {
      console.error('❌ Error starting background location tracking:', error);
      return false;
    }
  }

  static async stopBackgroundLocationTracking(): Promise<void> {
    try {
      console.log('=== STOPPING BACKGROUND LOCATION TRACKING ===');

      if (Platform.OS === 'web') {
        console.log('🌐 Web platform: No background tracking to stop');
        return;
      }

      // Check if task is registered
      const isRegistered = await TaskManager.isTaskRegisteredAsync(BACKGROUND_LOCATION_TASK);
      if (isRegistered) {
        await Location.stopLocationUpdatesAsync(BACKGROUND_LOCATION_TASK);
        console.log('✅ Background location tracking stopped');
      }

      // Stop background fetch
      const isFetchRegistered = await TaskManager.isTaskRegisteredAsync(BACKGROUND_FETCH_TASK);
      if (isFetchRegistered) {
        await BackgroundFetch.unregisterTaskAsync(BACKGROUND_FETCH_TASK);
        console.log('✅ Background fetch stopped');
      }

      console.log('✅ All background location services stopped');
    } catch (error) {
      console.error('❌ Error stopping background location tracking:', error);
    }
  }

  static async isBackgroundLocationActive(): Promise<boolean> {
    try {
      if (Platform.OS === 'web') {
        return false;
      }

      const isRegistered = await TaskManager.isTaskRegisteredAsync(BACKGROUND_LOCATION_TASK);
      return isRegistered;
    } catch (error) {
      console.error('Error checking background location status:', error);
      return false;
    }
  }
}