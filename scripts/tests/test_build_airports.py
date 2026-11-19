import unittest

import build_airports


def row(ident, kind='medium_airport', country='ES', lat='41.3', lon='2.1', elevation='12', iata=''):
    return {'ident': ident, 'type': kind, 'iso_country': country, 'latitude_deg': lat,
            'longitude_deg': lon, 'elevation_ft': elevation, 'iata_code': iata, 'name': ident}


class SelectTest(unittest.TestCase):
    def test_keeps_large_and_medium_airports_of_spain_and_portugal_inside_the_area(self):
        rows = [row('LEBL', iata='BCN'), row('LPPT', 'large_airport', 'PT', '38.78', '-9.14', '374'),
                row('LEXX', 'small_airport'), row('LFMP', country='FR'),
                row('GCLP', lat='27.9', lon='-15.4'), row('LEMH', lon='5.5')]
        airports = build_airports.select(rows)
        self.assertEqual(['BCN', 'LPPT'], [airport['code'] for airport in airports])

    def test_converts_the_elevation_from_feet_to_metres(self):
        [barcelona, madrid] = build_airports.select([row('LEBL', elevation='12'),
                                                     row('LEMD', lat='40.49', lon='-3.57',
                                                         elevation='1998')])
        self.assertEqual(3.7, barcelona['elevationM'])
        self.assertEqual(609.0, madrid['elevationM'])

    def test_refuses_an_airport_without_elevation(self):
        with self.assertRaises(ValueError):
            build_airports.select([row('LEBL', elevation='')])


if __name__ == '__main__':
    unittest.main()
