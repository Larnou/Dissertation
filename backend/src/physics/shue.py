import numpy as np


# Границы отсечения кодов пропуска OMNI. Реальный солнечный ветер лежит далеко внутри них.
_BZ_ABS_MAX_NT = 2000.0
_DP_MAX_NPA = 2000.0


class ShueModel:
    """
    Магнетопауза Shue et al. (1997): радиус r(θ) в Earth radii (R_E).

    Форма r = r0 (2 / (1 + cos θ))^α совпадает со статьёй 1998 года,
    но r0(Bz) и α(Bz, Dp) здесь — кусочно-линейные коэффициенты 1997 года,
    а не tanh/ln-формулы Shue et al. (1998).

    Входной DataFrame должен содержать GSM_X/Y/Z, Bz [nT], FP (динамическое давление) [nPa].
    Угол θ отсчитывается от оси Sun–Earth (+X GSM); cos θ = x / |r|.
    При Dp <= 0, нечисловых входах или |Bz|, Dp заведомо вне солнечного ветра r0 = nan.

    Note:
        При Bz < −11.4/0.14 нТл модель 1997 даёт r0 < 0. Модель 1998 этого не делает.
    """

    def __init__(self, data):
        """
        :param data: таблица с колонками GSM_X, GSM_Y, GSM_Z, Bz, FP.
        """

        self.data = data

    @staticmethod
    def get_r0(bz, dp):
        """
        Подошедшее расстояние r0 [R_E] по Shue et al. (1997).

        При Bz < 0: r0 = (11.4 + 0.14 Bz) Dp^(-1/6.6).
        При Bz >= 0: r0 = (11.4 + 0.013 Bz) Dp^(-1/6.6).
        Bz в нТл, Dp в нПа. Нефизичные и нечисловые входы дают nan, не 0.

        Args:
            bz: Bz GSM, нТл.
            dp: динамическое давление, нПа.

        Returns:
            r0 в R_E. nan, если давление неположительно или вход не является солнечным ветром.
        """

        bz_values = np.asarray(bz, dtype=np.float64)
        dp_values = np.asarray(dp, dtype=np.float64)
        base = np.where(bz_values < 0.0, 11.4 + 0.14 * bz_values, 11.4 + 0.013 * bz_values)
        with np.errstate(divide="ignore", invalid="ignore"):
            pressure_factor = np.power(dp_values, -1.0 / 6.6)
        r0 = base * pressure_factor
        invalid = (
            ~np.isfinite(bz_values)
            | ~np.isfinite(dp_values)
            | (dp_values <= 0.0)
            | (np.abs(bz_values) > _BZ_ABS_MAX_NT)
            | (dp_values > _DP_MAX_NPA)
        )
        return np.where(invalid, np.nan, r0)

    @staticmethod
    def get_alpha(bz, dp):
        """
        Показатель степени α модели Shue [безразмерный].
        """

        return (0.58 - 0.01 * bz) * (1 + 0.01 * dp)

    @staticmethod
    def get_r(r0, cos_theta, alpha):
        """
        Радиус магнетопаузы r(θ) = r0 · (2 / (1 + cos θ))^α [R_E].
        """

        return r0 * ((2 / (1 + cos_theta)) ** alpha)

    @staticmethod
    def get_cos_theta(x_coord, y_coord, z_coord):
        """
        cos θ = x / |r|; θ — угол от оси +X GSM.
        """

        radius = np.sqrt(x_coord ** 2 + y_coord ** 2 + z_coord ** 2)
        with np.errstate(divide="ignore", invalid="ignore"):
            cos_theta = x_coord / radius
        return cos_theta

    def model(self):
        """
        Массив радиуса магнетопаузы r [R_E] по строкам self.data.
        """

        x = self.data["GSM_X"]
        y = self.data["GSM_Y"]
        z = self.data["GSM_Z"]
        bz = self.data["Bz"]
        dp = self.data["FP"]

        cos_theta = self.get_cos_theta(x, y, z)
        alpha = self.get_alpha(bz, dp)
        r0 = self.get_r0(bz, dp)

        return self.get_r(r0, cos_theta, alpha)
