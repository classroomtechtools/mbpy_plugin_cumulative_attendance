from setuptools import setup, find_packages

setup(
    name='mbpy_plugin_cumulative_attendance',
    version='0.5',
    packages=find_packages(),
    entry_points='''
        [mbpy_plugins]
        cumulative-hr-attendance = mbpy_plugin_cumulative_attendance.homerooms:cli
        cumulative-class-attendance = mbpy_plugin_cumulative_attendance.classes:cli
        cumulative-combo-attendance = mbpy_plugin_cumulative_attendance.combo:cli
        cumulative_summary_report = mbpy_plugin_cumulative_attendance.combo:cumulative_summary_report
        [mbpy_extractors]
        from-class-attendance-records = mbpy_plugin_cumulative_attendance.extractors:extract_from_class_attendance_records
        from-hr-attendance-records = mbpy_plugin_cumulative_attendance.extractors:extract_from_hr_attendance_records
        from-combo-attendance-records = mbpy_plugin_cumulative_attendance.extractors:extract_from_combo_attendance_records
        [mbpy_chains]
        status-is-active = mbpy_plugin_cumulative_attendance.chains.status_is_active:chain_status_is_active
        status-counts = mbpy_plugin_cumulative_attendance.chains.status_counts:chain_status_counts
        status_breakdown = mbpy_plugin_cumulative_attendance.chains.status_breakdown:chain_status_breakdown
    ''',
)
